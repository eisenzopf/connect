//! Store-only original-attempt continuation. Synthetic SDP is not media evidence.
use super::*;
use std::sync::Arc;
fn fixture() -> (Fixture, String, PeerAuthorityRequest) {
    fixture_with(&[])
}
fn fixture_with(extra: &[&str]) -> (Fixture, String, PeerAuthorityRequest) {
    let mut f = Fixture::new();
    if !extra.is_empty() {
        let identity = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope
            .operations
            .extend(extra.iter().map(|operation| (*operation).to_owned()));
        f.keys[0] = f
            .store
            .issue(&identity, scope, crate::now() + 600)
            .unwrap()
            .id;
    }
    // Protected WebRTC offers are held by the bound Session writer's vault.
    f.install_signal_writer();
    let endpoint = extra_endpoint_for_transport(&f, EndpointTransport::Webrtc);
    verify_web_rtc(&f, &endpoint);
    let request = web_rtc_request(&f);
    (f, endpoint, request)
}
fn begun(
    f: &Fixture,
    request: &PeerAuthorityRequest,
    expiry: Option<i64>,
) -> (Arc<crate::NativeMediaOrigin>, crate::NativeOfferLease) {
    let mut proof = f.admit(request);
    if let Some(expiry) = expiry {
        proof.limit_expiry(expiry).unwrap();
    }
    f.store
        .prepare_native_offer_with_peer(&f.keys[0], &proof, Some(EndpointTransport::Webrtc))
        .unwrap();
    let (attempt, _) = f
        .store
        .begin_native_offer_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    let origin = f
        .store
        .native_media_origin_with_peer(&f.keys[0], &proof, &attempt)
        .unwrap();
    drop(proof);
    (origin, attempt)
}
#[test]
fn webrtc_continuation_reacquires_exact_original_authority_without_another_effect_or_idle_reader() {
    let (f, _, request) = fixture();
    let (origin, attempt) = begun(&f, &request, None);
    let scope = crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Write).unwrap();
    drop(f.store.try_acquire_authority(&[scope.clone()]).unwrap());
    for _ in 0..4 {
        let proof = f
            .store
            .resume_webrtc_offer_authority(
                &f.keys[0],
                &origin,
                &attempt,
                &AuthorityWait::new(Duration::from_secs(1)),
            )
            .unwrap();
        let read = f
            .store
            .native_media_read_with_peer(&origin, None, &proof)
            .unwrap();
        assert!(proof.current() && read.current());
        assert_eq!(
            read.target().runtime_connection_id,
            attempt.runtime_connection_id()
        );
        assert_eq!(read.target().connection.state, "preparing");
        assert!(f.store.try_acquire_authority(&[scope.clone()]).is_err());
        drop(read);
        drop(proof);
        drop(f.store.try_acquire_authority(&[scope.clone()]).unwrap());
        assert_eq!(f.count("native_offer_operations"), 1);
        assert_eq!(f.count("operation_effects"), 1);
    }
    let current = status(&f);
    assert_eq!(current.state, OperationState::Preparing);
    assert!(current.result.is_none());
}
#[test]
fn webrtc_continuation_current_media_read_does_not_require_command_sql_custody() {
    let (f, _, request) = fixture();
    let (origin, attempt) = begun(&f, &request, None);
    let proof = f
        .store
        .resume_webrtc_offer_authority(
            &f.keys[0],
            &origin,
            &attempt,
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    // An unrelated caller owns the command SQL mutex without changing state.
    // Current committed metadata is available through the bounded WAL readers;
    // the exact original proof still owns every required authority scope.
    let command_sql = f.store.connection().unwrap();
    let read = f.store.native_media_read_with_peer(&origin, None, &proof);
    assert!(
        read.is_ok(),
        "Current RTC control metadata contended with unrelated command SQL: {:?}",
        read.err().map(|error| error.code)
    );
    let read = read.unwrap();
    assert!(proof.current() && read.current());
    assert_eq!(
        read.target().runtime_connection_id,
        attempt.runtime_connection_id()
    );
    let scope = crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Write).unwrap();
    assert!(f.store.try_acquire_authority(&[scope.clone()]).is_err());
    drop(command_sql);
    drop(read);
    drop(proof);
    drop(f.store.try_acquire_authority(&[scope]).unwrap());
    assert_eq!(f.count("operation_effects"), 1);
}
#[test]
fn webrtc_continuation_current_media_read_refuses_busy_observers_without_fallback() {
    let (f, _, request) = fixture();
    let (origin, attempt) = begun(&f, &request, None);
    let proof = f
        .store
        .resume_webrtc_offer_authority(
            &f.keys[0],
            &origin,
            &attempt,
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    let observers = f
        .store
        .packet_connections
        .iter()
        .map(|connection| connection.lock().unwrap())
        .collect::<Vec<_>>();
    let error = f
        .store
        .native_media_read_with_peer(&origin, None, &proof)
        .err()
        .unwrap();
    assert_eq!(error.code, "authority-busy");
    assert!(proof.current());
    drop(observers);
    let read = f
        .store
        .native_media_read_with_peer(&origin, None, &proof)
        .unwrap();
    assert!(read.current());
    assert_eq!(
        read.target().runtime_connection_id,
        attempt.runtime_connection_id()
    );
    drop(read);
    drop(proof);
    let scope = crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Write).unwrap();
    drop(f.store.try_acquire_authority(&[scope]).unwrap());
    assert_eq!(f.count("operation_effects"), 1);
}
#[test]
fn webrtc_continuation_refuses_a_current_writer_and_preserves_original_uncertainty() {
    let (f, _, request) = fixture();
    let (origin, attempt) = begun(&f, &request, None);
    let scope = crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Write).unwrap();
    let writer = f.store.try_acquire_authority(&[scope]).unwrap();
    assert!(f
        .store
        .resume_webrtc_offer_authority(
            &f.keys[0],
            &origin,
            &attempt,
            &AuthorityWait::new(Duration::from_millis(20))
        )
        .is_err());
    drop(writer);
    assert!(f
        .store
        .resume_webrtc_offer_authority(
            &f.keys[0],
            &origin,
            &attempt,
            &AuthorityWait::new(Duration::from_secs(1))
        )
        .is_ok());
    assert_eq!(f.count("operation_effects"), 1);
    assert_eq!(status(&f).state, OperationState::Preparing);
}
#[test]
fn webrtc_continuation_cannot_substitute_a_credential_origin_or_attempt() {
    let (f, _, request) = fixture();
    let (origin, attempt) = begun(&f, &request, None);
    assert!(f
        .store
        .resume_webrtc_offer_authority(
            &f.keys[1],
            &origin,
            &attempt,
            &AuthorityWait::new(Duration::from_secs(1))
        )
        .is_err());
    let mut other = request.clone();
    let crate::PeerCommand::NativeConnectionOffer(intent) = &mut other.command else {
        panic!()
    };
    intent.operation_id = "other-offer".into();
    intent.connection_id = "other-connection".into();
    let (other_origin, other_attempt) = begun(&f, &other, None);
    for (source, lease) in [(&origin, &other_attempt), (&other_origin, &attempt)] {
        assert!(f
            .store
            .resume_webrtc_offer_authority(
                &f.keys[0],
                source,
                lease,
                &AuthorityWait::new(Duration::from_secs(1))
            )
            .is_err());
    }
    assert_eq!(f.count("operation_effects"), 2);
}
#[test]
fn webrtc_continuation_rechecks_current_credential_key_device_and_endpoint() {
    for kind in ["credential", "key", "device", "endpoint"] {
        let (f, endpoint, request) = fixture();
        let (origin, attempt) = begun(&f, &request, None);
        drop(
            f.store
                .resume_webrtc_offer_authority(
                    &f.keys[0],
                    &origin,
                    &attempt,
                    &AuthorityWait::new(Duration::from_secs(1)),
                )
                .unwrap(),
        );
        let command = match kind {
            "credential" => ProvisioningCommand::RevokeCredential {
                operation_id: "retire-origin".into(),
                credential_id: f.keys[0].clone(),
            },
            "key" => ProvisioningCommand::RevokeSigningKey {
                operation_id: "retire-origin".into(),
                key_id: "native-key-0".into(),
                expected_revision: 0,
            },
            "device" => ProvisioningCommand::RevokeDevice {
                operation_id: "retire-origin".into(),
                device_id: "device-0".into(),
                expected_revision: 0,
            },
            _ => ProvisioningCommand::RevokeEndpoint {
                operation_id: "retire-origin".into(),
                endpoint_id: endpoint,
                expected_revision: 1,
            },
        };
        f.store.execute_provisioning(&f.admin, command).unwrap();
        assert!(
            f.store
                .resume_webrtc_offer_authority(
                    &f.keys[0],
                    &origin,
                    &attempt,
                    &AuthorityWait::new(Duration::from_secs(1))
                )
                .is_err(),
            "{kind}"
        );
        assert_eq!(f.count("operation_effects"), 1);
        let ready: u64 = f
            .store
            .connection()
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM connections WHERE state IN ('ready','active')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(ready, 0);
    }
}
#[test]
fn webrtc_continuation_does_not_extend_the_original_source_expiry() {
    let (f, _, request) = fixture();
    let expires = crate::now() + 2;
    let (origin, attempt) = begun(&f, &request, Some(expires));
    let resumed = f
        .store
        .resume_webrtc_offer_authority(
            &f.keys[0],
            &origin,
            &attempt,
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    assert!(resumed.expires_at() <= expires);
    drop(resumed);
    std::thread::sleep(Duration::from_millis(2100));
    assert!(f
        .store
        .resume_webrtc_offer_authority(
            &f.keys[0],
            &origin,
            &attempt,
            &AuthorityWait::new(Duration::from_secs(1))
        )
        .is_err());
    assert_eq!(f.count("operation_effects"), 1);
    let expired = status(&f);
    // Expiry cannot prove whether the original physical effect happened.
    assert_eq!(expired.state, OperationState::Unknown);
    assert!(expired.result.is_none());
}
#[test]
fn native_quic_cannot_enter_the_webrtc_continuation() {
    let f = Fixture::new();
    let request = f.native_request(600);
    let proof = f.admit(&request);
    f.store
        .prepare_native_offer_with_peer(&f.keys[0], &proof, Some(EndpointTransport::Quic))
        .unwrap();
    let (attempt, _) = f
        .store
        .begin_native_offer_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    let origin = f
        .store
        .native_media_origin_with_peer(&f.keys[0], &proof, &attempt)
        .unwrap();
    drop(proof);
    assert!(f
        .store
        .resume_webrtc_offer_authority(
            &f.keys[0],
            &origin,
            &attempt,
            &AuthorityWait::new(Duration::from_secs(1))
        )
        .is_err());
    assert_eq!(f.count("operation_effects"), 1);
}
#[test]
fn webrtc_continuation_refuses_departed_session_membership() {
    let (f, _, request) = fixture();
    let (origin, attempt) = begun(&f, &request, None);
    f.store
        .execute(
            &f.keys[0],
            &Operation::SessionControl {
                request: Request {
                    operation_id: "origin-left".into(),
                    conversation_id: f.cid.clone(),
                    session_id: "session".into(),
                    by_participant: Some(f.pids[0].clone()),
                    expected_revision: Some(3),
                    action: Action::Leave {
                        participant_id: f.pids[0].clone(),
                    },
                },
            },
        )
        .unwrap();
    assert!(f
        .store
        .resume_webrtc_offer_authority(
            &f.keys[0],
            &origin,
            &attempt,
            &AuthorityWait::new(Duration::from_secs(1))
        )
        .is_err());
    assert_eq!(f.count("operation_effects"), 1);
}
#[test]
fn webrtc_continuation_cannot_complete_a_cancelled_original_attempt() {
    let (f, _, request) = fixture();
    let (origin, attempt) = begun(&f, &request, None);
    f.store
        .execute_operation_action(
            &f.admin,
            OperationAction::Cancel {
                operation_id: "cancel-original".into(),
                target_operation_id: attempt.operation_id().into(),
                reason: Some("controlled continuation fixture".into()),
            },
        )
        .unwrap();
    assert!(f
        .store
        .resume_webrtc_offer_authority(
            &f.keys[0],
            &origin,
            &attempt,
            &AuthorityWait::new(Duration::from_secs(1))
        )
        .is_err());
    let record = status(&f);
    assert!(record.cancel_requested);
    assert!(record.result.is_none());
    assert_eq!(f.count("operation_effects"), 1);
}
#[test]
fn webrtc_continuation_preserves_caller_cancellation() {
    let (f, _, request) = fixture();
    let (origin, attempt) = begun(&f, &request, None);
    let wait = AuthorityWait::new(Duration::from_secs(1));
    wait.cancel();
    let error = f
        .store
        .resume_webrtc_offer_authority(&f.keys[0], &origin, &attempt, &wait)
        .err()
        .unwrap();
    assert_eq!(error.code, "cancelled");
    assert_eq!(f.count("operation_effects"), 1);
}
#[test]
fn webrtc_continuation_wait_does_not_outlive_original_source_budget() {
    let (f, _, request) = fixture();
    let (origin, attempt) = begun(&f, &request, Some(crate::now() + 2));
    let scope = crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Write).unwrap();
    let writer = f.store.try_acquire_authority(&[scope]).unwrap();
    let start = std::time::Instant::now();
    assert!(f
        .store
        .resume_webrtc_offer_authority(
            &f.keys[0],
            &origin,
            &attempt,
            &AuthorityWait::new(Duration::from_secs(10))
        )
        .is_err());
    assert!(
        start.elapsed() < Duration::from_secs(3),
        "continuation renewed its original source budget while waiting"
    );
    drop(writer);
    assert_eq!(f.count("operation_effects"), 1);
}

fn original_for_activation(
    transport: EndpointTransport,
) -> (
    Fixture,
    Arc<crate::NativeMediaOrigin>,
    crate::NativeOfferLease,
) {
    let f = Fixture::new();
    let mut request = if transport == EndpointTransport::Webrtc {
        web_rtc_request(&f)
    } else {
        f.native_request(600)
    };
    if transport == EndpointTransport::Webtransport {
        let crate::PeerCommand::NativeConnectionOffer(intent) = &mut request.command else {
            panic!()
        };
        intent.offer["substrate"] = json!("webtransport");
    }
    if transport != EndpointTransport::Quic {
        let endpoint = extra_endpoint_for_transport(&f, transport.clone());
        verify_web_rtc(&f, &endpoint);
    }
    let proof = f.admit(&request);
    f.store
        .prepare_native_offer_with_peer(&f.keys[0], &proof, Some(transport))
        .unwrap();
    let (attempt, _) = f
        .store
        .begin_native_offer_with_peer(&f.keys[0], &proof)
        .unwrap()
        .unwrap();
    let origin = f
        .store
        .native_media_origin_with_peer(&f.keys[0], &proof, &attempt)
        .unwrap();
    drop(proof);
    (f, origin, attempt)
}

#[test]
fn private_activation_holds_original_writer_through_busy_lease_observation() {
    let (f, origin, attempt) = original_for_activation(EndpointTransport::Quic);
    let mut second = f.enrolled_request(0, "native");
    let crate::PeerCommand::NativeConnectionOffer(next) = &mut second.command else {
        panic!()
    };
    next.operation_id = "distinct-operation".into();
    assert_eq!(next.connection_id, attempt.connection_id());
    let collision = f
        .store
        .admit_session_offer_peer(&second, &AuthorityWait::new(Duration::from_secs(1)));
    assert_eq!(collision.err().unwrap().code, "conflict");
    let attempt = Arc::new(attempt);
    let pending = f
        .store
        .begin_offer_activation(
            &f.keys[0],
            origin.clone(),
            attempt.clone(),
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    let busy = f.store.connection().unwrap();
    let mut wake = crate::NativeRecoveryWait::default();
    let refused = wake.recording(|| pending.observe(&f.store));
    assert_eq!(refused.err().unwrap().code, "authority-busy");
    assert!(wake.blocked());
    drop(busy);
    // Contention did not open a gap in the Write interval.
    assert_eq!(
        f.store
            .try_native_media_read(&origin, None)
            .err()
            .unwrap()
            .code,
        "authority-busy"
    );
    let (writer, read) = pending.observe(&f.store).unwrap();
    drop(pending);
    assert!(writer.current() && read.current());
    assert_eq!(
        read.target().runtime_connection_id,
        attempt.runtime_connection_id()
    );
    assert!(writer.expires_at() <= attempt.expires_at());
    drop((read, writer));
    assert!(f
        .store
        .try_native_media_read(&origin, None)
        .unwrap()
        .current());
    assert_eq!(f.count("native_offer_operations"), 1);
    assert_eq!(f.count("operation_effects"), 1);
}

#[test]
fn original_native_activation_takes_write_for_all_three_transports_without_new_attempt_or_expiry() {
    for transport in [
        EndpointTransport::Quic,
        EndpointTransport::Webtransport,
        EndpointTransport::Webrtc,
    ] {
        let (f, origin, attempt) = original_for_activation(transport);
        let read = f.store.try_native_media_read(&origin, None).unwrap();
        let blocked = f.store.resume_native_offer_activation_authority(
            &f.keys[0],
            &origin,
            &attempt,
            &AuthorityWait::new(Duration::from_millis(20)),
        );
        let code = blocked.as_ref().err().map(|error| error.code.clone());
        drop(blocked);
        drop(read);
        assert_eq!(
            code.as_deref(),
            Some("authority-busy"),
            "public activation overlapped an original read"
        );
        let writer = f
            .store
            .resume_native_offer_activation_authority(
                &f.keys[0],
                &origin,
                &attempt,
                &AuthorityWait::new(Duration::from_secs(1)),
            )
            .unwrap();
        assert!(writer.current() && writer.expires_at() <= attempt.expires_at());
        let blocked = f.store.try_native_media_read(&origin, None);
        let code = blocked.as_ref().err().map(|error| error.code.clone());
        drop(blocked);
        let current = f
            .store
            .native_media_read_with_peer(&origin, None, &writer)
            .unwrap();
        assert_eq!(
            current.target().runtime_connection_id,
            attempt.runtime_connection_id()
        );
        drop(current);
        drop(writer);
        assert_eq!(code.as_deref(), Some("authority-busy"));
        assert_eq!(f.count("native_offer_operations"), 1);
        assert_eq!(f.count("operation_effects"), 1);
        assert!(f
            .store
            .try_native_media_read(&origin, None)
            .unwrap()
            .current());
    }
}

#[test]
fn original_native_ready_publication_rejects_read_before_observing_a_core_result() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct NeverObserved(AtomicUsize);
    impl crate::NativeOfferRuntimeObservation for NeverObserved {
        fn observe(&self) -> connect_protocol::Result<crate::NativeOfferObservation> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Err(connect_protocol::Error::forbidden())
        }
    }
    let (f, _, request) = fixture();
    let (origin, attempt) = begun(&f, &request, None);
    let read = f
        .store
        .resume_webrtc_offer_authority(
            &f.keys[0],
            &origin,
            &attempt,
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    let observed = NeverObserved(AtomicUsize::new(0));
    let result = f
        .store
        .complete_native_offer_with_peer(&f.keys[0], &attempt, &read, &observed);
    let refused = result.is_err();
    drop(result);
    drop(read);
    assert!(refused);
    assert_eq!(
        observed.0.load(Ordering::Relaxed),
        0,
        "read-only publication crossed the current activation boundary"
    );
    assert_eq!(status(&f).state, OperationState::Preparing);
}

#[test]
fn native_offer_activation_preserves_sibling_media_readers_and_commits_once() {
    use crate::{
        AuthorityMode, AuthorityScope, NativeOfferObservation, NativeOfferRuntimeObservation,
        NativeReadyObservation,
    };
    use connect_protocol::native_streams::CodecBinding;

    struct RuntimeReady(NativeReadyObservation, CodecBinding);

    impl NativeOfferRuntimeObservation for RuntimeReady {
        fn observe(&self) -> connect_protocol::Result<NativeOfferObservation> {
            Ok(NativeOfferObservation::Ready(self.0.clone()))
        }

        fn bindings(&self) -> connect_protocol::Result<Vec<CodecBinding>> {
            Ok(vec![self.1.clone()])
        }
    }

    for transport in [
        EndpointTransport::Quic,
        EndpointTransport::Webtransport,
        EndpointTransport::Webrtc,
    ] {
        let (f, origin, attempt) = original_for_activation(transport);
        let wait = AuthorityWait::new(Duration::from_secs(1));
        // Exact identity metadata from separate control readers. Neither reader
        // owns this Conversation or the Connection being activated.
        let owner = f.store.read_authority(&f.keys[0], None, &wait).unwrap();
        let sibling = f.store.read_authority(&f.keys[1], None, &wait).unwrap();
        let conversation = AuthorityScope::conversation(&f.cid, AuthorityMode::Read).unwrap();
        let sibling_connection =
            AuthorityScope::connection("sibling-media", AuthorityMode::Read).unwrap();
        let sibling_media = f
            .store
            .try_acquire_authority(&[conversation.clone(), sibling_connection.clone()])
            .unwrap();
        let writer = f
            .store
            .resume_native_offer_activation_authority(
                &f.keys[0],
                &origin,
                &attempt,
                &AuthorityWait::new(Duration::from_secs(1)),
            )
            .expect("initial offer activation waited behind sibling media");
        let connection =
            AuthorityScope::connection(origin.connection_id(), AuthorityMode::Write).unwrap();
        let scopes = crate::Store::peer_scopes(&writer);
        assert!(f
            .store
            .authority_covers(scopes, &[conversation.clone(), connection.clone()]));
        assert!(!f
            .store
            .authority_covers(scopes, &[conversation.write_scope()]));
        assert!(f.store.try_acquire_authority(&[connection]).is_err());
        assert!(f
            .store
            .try_acquire_authority(&[conversation, sibling_connection])
            .is_ok());
        for credential in &f.keys[..2] {
            let identity = f.store.revalidate(credential).unwrap().identity_id;
            let read = AuthorityScope::identity(&identity, AuthorityMode::Read).unwrap();
            let write = AuthorityScope::identity(&identity, AuthorityMode::Write).unwrap();
            assert!(f.store.authority_covers(scopes, &[read]));
            assert!(!f.store.authority_covers(scopes, &[write]));
        }
        let read = f
            .store
            .native_media_read_with_peer(&origin, None, &writer)
            .unwrap();
        let target = read.target();
        let stream = target.offer["streams_offered"][0]["id"]
            .as_str()
            .unwrap()
            .to_owned();
        let ready = RuntimeReady(
            NativeReadyObservation {
                private_consultation: target.private_consultation.clone(),
                handoff_preparation: target.handoff_preparation,
                conversation_id: target.connection.conversation_id.clone(),
                session_id: target.connection.session_id.clone(),
                runtime_connection_id: target.runtime_connection_id.clone(),
                participant_id: target.connection.participant_id.clone(),
                membership_epoch: target.connection.membership_epoch,
                endpoint_id: target.connection.endpoint_id.clone(),
                device_id: target.device_id.clone(),
                generation: attempt.generation(),
                stream_revision: 1,
                participant_revision: 1,
                streams: vec![stream.clone()],
            },
            CodecBinding {
                stream_id: stream,
                medium: "audio".into(),
                direction: "sendrecv".into(),
                codec: json!({"name":"g.711-mu","sample_rate":8000,"channels":1}),
                stream_local_id: 1,
                stream_generation: 1,
                connection_generation: attempt.generation(),
            },
        );
        let completed = f
            .store
            .complete_native_offer_with_peer(&f.keys[0], &attempt, &writer, &ready)
            .unwrap();
        assert_eq!(completed.state, OperationState::Completed);
        assert_eq!(completed.record_id, attempt.record_id());
        drop(read);
        drop(writer);
        drop(owner);
        drop(sibling);
        drop(sibling_media);
        assert_eq!(f.count("native_offer_operations"), 1);
        assert_eq!(f.count("operation_effects"), 1);
        assert_eq!(f.count("native_connection_lifetimes"), 1);
    }
}

/// Each recovering variant, on the original lease and proof: the refusal
/// leaves exactly its contended lock's release armed, and the same call
/// succeeds after that release.
#[tokio::test]
async fn recovering_variants_keep_the_exact_release_of_a_real_lease_attempt() {
    use crate::{NativeOfferObservation, NativeOfferRuntimeObservation, NativeRecoveryWait};
    struct Absent(String, u64);
    impl NativeOfferRuntimeObservation for Absent {
        fn observe(&self) -> connect_protocol::Result<NativeOfferObservation> {
            Ok(NativeOfferObservation::Retired {
                runtime_connection_id: self.0.clone(),
                generation: self.1,
            })
        }
    }
    async fn pending(wake: &mut NativeRecoveryWait) -> bool {
        tokio::select! {
            biased;
            _ = wake.released() => false,
            _ = std::future::ready(()) => true,
        }
    }
    let until = Duration::from_secs(5);
    let (f, _, request) = fixture();
    let (origin, attempt) = begun(&f, &request, None);
    let mut wake = NativeRecoveryWait::default();

    // Media read: every packet observer slot is in use.
    let writer = f
        .store
        .resume_native_offer_activation_authority(
            &f.keys[0],
            &origin,
            &attempt,
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    let observation = f.store.packet_connections.observe().unwrap();
    let mut slots = Vec::new();
    while let Ok(slot) = f.store.try_packet_connection(&observation) {
        slots.push(slot);
    }
    assert!(!slots.is_empty());
    let refused = f
        .store
        .native_media_read_with_peer_recovering(&origin, None, &writer, &mut wake)
        .map(drop);
    assert_eq!(refused.unwrap_err().code, "authority-busy");
    assert!(wake.blocked());
    assert!(pending(&mut wake).await);
    // An unrelated SQL release is not the observer slot it waits for.
    drop(f.store.connection().unwrap());
    assert!(pending(&mut wake).await);
    slots.pop();
    tokio::time::timeout(until, wake.released()).await.unwrap();
    f.store
        .native_media_read_with_peer_recovering(&origin, None, &writer, &mut wake)
        .map(drop)
        .unwrap();
    assert!(!wake.blocked());
    drop(slots);
    drop(writer);

    // Settlement: the primary SQL connection is in use past the budget.
    let absent = Absent(attempt.runtime_connection_id().into(), attempt.generation());
    let held = f.store.connection().unwrap();
    let refused = f.store.settle_native_offer_cleanup_recovering(
        &attempt,
        &absent,
        &AuthorityWait::new(Duration::from_millis(30)),
        &mut wake,
    );
    assert_eq!(refused.unwrap_err().code, "authority-busy");
    assert!(wake.blocked());
    assert!(pending(&mut wake).await);
    drop(held);
    tokio::time::timeout(until, wake.released()).await.unwrap();
    f.store
        .settle_native_offer_cleanup_recovering(
            &attempt,
            &absent,
            &AuthorityWait::new(Duration::from_secs(1)),
            &mut wake,
        )
        .unwrap();
    assert!(!wake.blocked());
}

/// Local absence, as the adapters of a restarted process observe it.
struct RestartAbsent;
impl crate::NativeOfferRecoveryObservation for RestartAbsent {
    fn observe_retired(
        &self,
        core: &str,
        generation: u64,
    ) -> connect_protocol::Result<crate::NativeOfferObservation> {
        Ok(crate::NativeOfferObservation::Retired {
            runtime_connection_id: core.into(),
            generation,
        })
    }
}
struct Absent(String, u64);
impl crate::NativeOfferRuntimeObservation for Absent {
    fn observe(&self) -> connect_protocol::Result<crate::NativeOfferObservation> {
        Ok(crate::NativeOfferObservation::Retired {
            runtime_connection_id: self.0.clone(),
            generation: self.1,
        })
    }
}

/// Publish the original offer through the ordinary Store completion.
fn complete(f: &Fixture, origin: &crate::NativeMediaOrigin, attempt: &crate::NativeOfferLease) {
    use connect_protocol::native_streams::CodecBinding;
    struct Ready(crate::NativeReadyObservation, CodecBinding);
    impl crate::NativeOfferRuntimeObservation for Ready {
        fn observe(&self) -> connect_protocol::Result<crate::NativeOfferObservation> {
            Ok(crate::NativeOfferObservation::Ready(self.0.clone()))
        }
        fn bindings(&self) -> connect_protocol::Result<Vec<CodecBinding>> {
            Ok(vec![self.1.clone()])
        }
    }
    let writer = f
        .store
        .resume_native_offer_activation_authority(
            &f.keys[0],
            origin,
            attempt,
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    let read = f
        .store
        .native_media_read_with_peer(origin, None, &writer)
        .unwrap();
    let target = read.target();
    let stream = target.offer["streams_offered"][0]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let ready = Ready(
        crate::NativeReadyObservation {
            private_consultation: target.private_consultation.clone(),
            handoff_preparation: target.handoff_preparation,
            conversation_id: target.connection.conversation_id.clone(),
            session_id: target.connection.session_id.clone(),
            runtime_connection_id: target.runtime_connection_id.clone(),
            participant_id: target.connection.participant_id.clone(),
            membership_epoch: target.connection.membership_epoch,
            endpoint_id: target.connection.endpoint_id.clone(),
            device_id: target.device_id.clone(),
            generation: attempt.generation(),
            stream_revision: 1,
            participant_revision: 1,
            streams: vec![stream.clone()],
        },
        CodecBinding {
            stream_id: stream,
            medium: "audio".into(),
            direction: "sendrecv".into(),
            codec: json!({"name":"g.711-mu","sample_rate":8000,"channels":1}),
            stream_local_id: 1,
            stream_generation: 1,
            connection_generation: attempt.generation(),
        },
    );
    let completed = f
        .store
        .complete_native_offer_with_peer(&f.keys[0], attempt, &writer, &ready)
        .unwrap();
    assert_eq!(completed.state, OperationState::Completed);
}

/// The transport an unproven offer used is still attached somewhere.
struct StillLive;
impl crate::NativeOfferRecoveryObservation for StillLive {
    fn observe_retired(
        &self,
        _: &str,
        _: u64,
    ) -> connect_protocol::Result<crate::NativeOfferObservation> {
        Err(connect_protocol::Error::new(
            "reconciliation-required",
            "Native route cleanup is not confirmed",
        ))
    }
}

/// What the next process finds: the files, and nothing of the old runtime.
struct Stopped {
    _dir: tempfile::TempDir,
    path: std::path::PathBuf,
    key: String,
    runtime: String,
    saved: Option<
        crate::connection_control::tests::native_stream_authority::signal_fixture::SavedSessions,
    >,
}
/// Its successor before the Session writer is bound.
struct Successor {
    /// Restored after the bind, as the service does it.
    host: Option<
        crate::connection_control::tests::native_stream_authority::signal_fixture::TaskSessionHost,
    >,
    saved: Option<
        crate::connection_control::tests::native_stream_authority::signal_fixture::SavedSessions,
    >,
    key: String,
    store: Store,
    writer: Arc<connect_durable::Durable>,
}
fn stopped(f: Fixture) -> Stopped {
    let runtime = f.store.runtime_epoch().to_owned();
    let path = f.store.path().to_owned();
    let key = f.keys[0].clone();
    let Fixture {
        _dir,
        store,
        signal_writer,
        packet_scope,
        _session_host,
        ..
    } = f;
    drop(packet_scope);
    drop(store);
    // The test Session host's reader also holds this installation.
    let saved = _session_host.unwrap().stop_for_restart();
    Arc::try_unwrap(signal_writer.unwrap())
        .ok()
        .unwrap()
        .close();
    Stopped {
        _dir,
        path,
        key,
        runtime,
        saved: Some(saved),
    }
}
impl Stopped {
    fn open(&mut self) -> Successor {
        let store = Store::open(&self.path, Limits::default()).unwrap();
        assert_ne!(store.runtime_epoch(), self.runtime);
        let writer =
            crate::connection_control::tests::native_stream_authority::open_signal_writer(&store);
        store.prepare_runtime_identities(&writer).unwrap();
        Successor {
            host: None,
            saved: self.saved.take(),
            key: self.key.clone(),
            store,
            writer,
        }
    }
    fn close(&mut self, next: Successor) {
        self.runtime = next.store.runtime_epoch().to_owned();
        drop(next.store);
        self.saved = match next.host {
            Some(host) => Some(host.stop_for_restart()),
            None => next.saved,
        };
        Arc::try_unwrap(next.writer).ok().unwrap().close();
    }
}
impl Successor {
    fn bind(&mut self) {
        self.store.bind_session_writer(&self.writer).unwrap();
        let saved = self.saved.take().unwrap();
        self.host = Some(self.store.restored_session_host_for_test(saved, &self.key));
    }
    /// Operation state, connection state and whether a lifetime is open.
    fn state(&self, record: &str) -> (String, Option<String>, bool) {
        offer_state(&self.store, record)
    }
    fn problem(&self, record: &str) -> Option<String> {
        self.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT json_extract(problem_json,'$.code') FROM current_native_operations WHERE record_id=?1",
                [record],
                |r| r.get(0),
            )
            .unwrap()
    }
    fn facts(&self) -> u64 {
        command_facts(&self.store)
    }
    /// A client repeats the original offer. No proof or no lease: no dispatch.
    fn redispatched(&self, key: &str, request: &PeerAuthorityRequest) -> bool {
        let Ok(proof) = self
            .store
            .admit_peer_authority(request, &AuthorityWait::new(Duration::from_secs(1)))
        else {
            return false;
        };
        matches!(
            self.store.begin_native_offer_with_peer(key, &proof),
            Ok(Some(_))
        )
    }
}
fn offer_state(store: &Store, record: &str) -> (String, Option<String>, bool) {
    store
        .connection()
        .unwrap()
        .query_row(
            "SELECT o.state,c.state,EXISTS(SELECT 1 FROM current_native_lifetimes l WHERE l.operation_record_id=o.record_id AND l.retired=0) FROM current_native_operations o LEFT JOIN current_native_connections c ON c.id=o.connection_id WHERE o.record_id=?1",
            [record],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap()
}
fn command_facts(store: &Store) -> u64 {
    store
        .connection()
        .unwrap()
        .query_row(
            "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=?1",
            [connect_durable::session_journal::SUBJECT_NATIVE_COMMAND],
            |r| r.get(0),
        )
        .unwrap()
}
fn settled(state: &str) -> (String, Option<String>, bool) {
    (state.into(), Some("retired".into()), false)
}

/// A retirement the old process could not record is settled from the journal
/// by the next one, after the bind and only once.
fn restart_settles_unrecorded_retirement(completed: bool) {
    let (f, _, request) = fixture();
    let (origin, attempt) = begun(&f, &request, None);
    if completed {
        complete(&f, &origin, &attempt);
    }
    drop(origin);
    let record = attempt.record_id().to_owned();
    let before = offer_state(&f.store, &record);
    // Another process holds the SQLite writer: no in-process release.
    let other = rusqlite::Connection::open(f.store.path()).unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    let refused = f.store.settle_native_offer_cleanup_with_wait(
        &attempt,
        &Absent(
            attempt.runtime_connection_id().to_owned(),
            attempt.generation(),
        ),
        &AuthorityWait::new(Duration::from_secs(1)),
    );
    assert_eq!(refused.unwrap_err().code, "storage-unavailable");
    other.execute_batch("ROLLBACK").unwrap();
    drop(other);
    assert_eq!(
        offer_state(&f.store, &record),
        before,
        "no retirement was claimed"
    );

    let mut old = stopped(f);
    let mut next = old.open();
    let left = next.state(&record).0;
    assert_eq!(left, if completed { "completed" } else { "preparing" });
    // Before the bind nothing can be settled. Every entry says so, and the
    // command is still fenced against a second dispatch.
    for refused in [
        next.store
            .recover_native_offer_cleanup(&RestartAbsent)
            .map(|_| ()),
        next.store.recover_native_offers(256).map(|_| ()),
        next.store.fence_unsettled_native_commands().map(|_| ()),
    ] {
        assert_eq!(refused.unwrap_err().code, "authority-unavailable");
    }
    let facts = next.facts();
    assert!(!next.redispatched(&old.key, &request));
    next.bind();
    assert!(!next.redispatched(&old.key, &request));
    assert!(next
        .store
        .settle_native_offer_cleanup(
            &attempt,
            &Absent(
                attempt.runtime_connection_id().to_owned(),
                attempt.generation()
            )
        )
        .is_err());
    // The repeated original may record the lost attempt as uncertain. It
    // never claims a retirement: only the recovery below has that proof.
    let uncertain = if completed { "completed" } else { "unknown" };
    assert_eq!(next.state(&record).0, uncertain);
    assert!(next.facts() <= facts + 1);
    let facts = next.facts();

    assert_eq!(
        next.store
            .recover_native_offer_cleanup(&RestartAbsent)
            .unwrap(),
        1
    );
    let outcome = settled(if completed { "completed" } else { "failed" });
    assert_eq!(next.state(&record), outcome);
    assert_eq!(
        next.problem(&record).as_deref(),
        (!completed).then_some("interrupted")
    );
    assert_eq!(next.facts(), facts + 1);

    // This process ends here too. The next recovery has nothing to repeat.
    old.close(next);
    let mut last = old.open();
    last.bind();
    assert_eq!(
        last.store
            .recover_native_offer_cleanup(&RestartAbsent)
            .unwrap(),
        0
    );
    assert_eq!(last.store.recover_native_offers(256).unwrap(), 0);
    assert!(last
        .store
        .fence_unsettled_native_commands()
        .unwrap()
        .is_empty());
    assert_eq!(last.state(&record), outcome);
    assert_eq!(last.facts(), facts + 1);
    assert!(!last.redispatched(&old.key, &request));
}

#[test]
fn restart_settles_an_unrecorded_retirement_of_an_unconfirmed_offer() {
    restart_settles_unrecorded_retirement(false);
}

#[test]
fn restart_settles_an_unrecorded_retirement_of_a_completed_offer() {
    restart_settles_unrecorded_retirement(true);
}

/// Without proof of release the offer is fenced, not settled, and startup
/// continues. A confirmed offer keeps its result and is only counted.
fn restart_fences_an_unproven_offer(completed: bool) {
    let (f, _, request) = fixture();
    let (origin, attempt) = begun(&f, &request, None);
    if completed {
        complete(&f, &origin, &attempt);
    }
    drop(origin);
    let record = attempt.record_id().to_owned();
    let mut old = stopped(f);
    let mut next = old.open();
    next.bind();
    assert_eq!(
        next.store.recover_native_offer_cleanup(&StillLive).unwrap(),
        0
    );
    let found = if completed { "completed" } else { "preparing" };
    let counts = next.store.fence_unsettled_native_commands().unwrap();
    assert_eq!(
        counts.into_iter().collect::<Vec<_>>(),
        [(("connection.offer".to_owned(), found.to_owned()), 1)]
    );
    let fenced = if completed { "completed" } else { "unknown" };
    assert_eq!(next.state(&record).0, fenced);
    assert!(!next.redispatched(&old.key, &request));
    // A later proof of release still settles it.
    old.close(next);
    let mut last = old.open();
    last.bind();
    assert_eq!(
        last.store
            .recover_native_offer_cleanup(&RestartAbsent)
            .unwrap(),
        1
    );
    assert_eq!(
        last.state(&record),
        settled(if completed { "completed" } else { "failed" })
    );
}

#[test]
fn restart_fences_an_unconfirmed_offer_without_proof_of_release() {
    restart_fences_an_unproven_offer(false);
}

#[test]
fn restart_counts_a_completed_offer_without_proof_of_release() {
    restart_fences_an_unproven_offer(true);
}

/// Never begun: expiry settles it if that has passed, else the restart fence.
fn restart_fails_an_offer_never_begun(expired: bool) {
    let (f, _, request) = fixture();
    let mut proof = f.admit(&request);
    if expired {
        proof.limit_expiry(crate::now() + 2).unwrap();
    }
    f.store
        .prepare_native_offer_with_peer(&f.keys[0], &proof, Some(EndpointTransport::Webrtc))
        .unwrap();
    let accepted = f
        .store
        .accept_native_offer_with_peer(&f.keys[0], &proof)
        .unwrap();
    let record = accepted.record_id.clone();
    drop(proof);
    let mut old = stopped(f);
    while expired && accepted.expires_at.unwrap() > crate::now() {
        std::thread::sleep(Duration::from_millis(100));
    }
    let mut next = old.open();
    next.bind();
    assert_eq!(next.state(&record).0, "accepted");
    assert_eq!(
        next.store
            .recover_native_offer_cleanup(&RestartAbsent)
            .unwrap(),
        0
    );
    assert_eq!(
        next.store.recover_native_offers(256).unwrap(),
        u32::from(expired)
    );
    let counts = next.store.fence_unsettled_native_commands().unwrap();
    assert_eq!(counts.len(), usize::from(!expired), "{counts:?}");
    assert_eq!(next.state(&record).0, "failed");
    assert_eq!(
        next.problem(&record).as_deref(),
        (!expired).then_some("interrupted")
    );
    assert!(!next.redispatched(&old.key, &request));
}

#[test]
fn restart_expires_an_offer_that_was_admitted_and_never_begun() {
    restart_fails_an_offer_never_begun(true);
}

#[test]
fn restart_interrupts_an_unexpired_offer_that_was_never_begun() {
    restart_fails_an_offer_never_begun(false);
}

#[test]
fn repair_opens_with_a_begun_offer_and_leaves_it_to_the_next_runtime() {
    let (f, _, request) = fixture();
    let (origin, attempt) = begun(&f, &request, None);
    drop(origin);
    let record = attempt.record_id().to_owned();
    let facts = command_facts(&f.store);
    let mut old = stopped(f);
    let repair = Store::open_for_recovery(&old.path, Limits::default()).unwrap();
    assert_eq!(command_facts(&repair), facts);
    drop(repair);
    let mut next = old.open();
    next.bind();
    assert_eq!(next.state(&record).0, "preparing");
    assert_eq!(
        next.store
            .recover_native_offer_cleanup(&RestartAbsent)
            .unwrap(),
        1
    );
    assert_eq!(next.state(&record), settled("failed"));
}

/// The startup fence settles what an earlier runtime left, never its own work.
#[test]
fn the_startup_fence_leaves_this_runtimes_own_offer_alone() {
    let (f, _, request) = fixture();
    let (origin, attempt) = begun(&f, &request, None);
    let record = attempt.record_id().to_owned();
    let facts = command_facts(&f.store);
    assert!(f
        .store
        .fence_unsettled_native_commands()
        .unwrap()
        .is_empty());
    assert_eq!(offer_state(&f.store, &record).0, "preparing");
    assert_eq!(command_facts(&f.store), facts);
    complete(&f, &origin, &attempt);
    assert!(f
        .store
        .fence_unsettled_native_commands()
        .unwrap()
        .is_empty());
    assert_eq!(offer_state(&f.store, &record).0, "completed");
}

/// Skipping journaled commands at open must not skip their authentication.
#[test]
fn restart_refuses_a_forged_journal_command() {
    let (f, _, request) = fixture();
    let (origin, attempt) = begun(&f, &request, None);
    drop(origin);
    let record = attempt.record_id().to_owned();
    let old = stopped(f);
    let load = || {
        let store = Store::open(&old.path, Limits::default())?;
        store.load_runtime_memberships()
    };
    load().unwrap();
    let forge = |from: &str, to: &str| {
        assert_eq!(from.len(), to.len());
        rusqlite::Connection::open(&old.path)
            .unwrap()
            .execute(
                "UPDATE durable_journal_facts SET body=CAST(replace(CAST(body AS TEXT),?1,?2) AS BLOB) WHERE subject_kind=?3 AND instr(CAST(body AS TEXT),?1)>0",
                rusqlite::params![from, to, connect_durable::session_journal::SUBJECT_NATIVE_COMMAND],
            )
            .unwrap()
    };
    // One changed character in the signed effect identity.
    let effect = attempt.effect_id().to_owned();
    let last = if effect.ends_with('0') { '1' } else { '0' };
    let forged = format!("{}{last}", &effect[..effect.len() - 1]);
    assert_eq!(forge(&effect, &forged), 1, "{record}");
    assert!(load().is_err());
    assert_eq!(forge(&forged, &effect), 1);
    load().unwrap();
}

/// Streams in the order the server recovers them: a begun command becomes
/// uncertain and one never begun fails. Neither is dispatched again.
fn restart_settles_a_stream(begin: bool) {
    use connect_protocol::native_streams::{Command, Intent};
    let (f, _, request) = fixture_with(&["stream.subscribe"]);
    let (origin, attempt) = begun(&f, &request, None);
    complete(&f, &origin, &attempt);
    drop(origin);
    let mut stream = request.clone();
    let crate::PeerCommand::NativeConnectionOffer(offer) = &request.command else {
        panic!("offer request")
    };
    stream.command = crate::PeerCommand::NativeStream(Intent {
        operation_id: "select-audio".into(),
        conversation_id: offer.conversation_id.clone(),
        session_id: offer.session_id.clone(),
        connection_id: offer.connection_id.clone(),
        expected_revision: Some(1),
        by_participant: None,
        command: Command::Subscribe,
        payload: json!({"subscriptions":[{"from_participant":f.pids[1],"kinds":["audio"]}]}),
    });
    let proof = f.admit(&stream);
    let record = f
        .store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap()
        .record_id
        .clone();
    if begin {
        f.store
            .begin_native_stream_with_peer(&f.keys[0], &proof)
            .unwrap()
            .unwrap();
    }
    drop(proof);
    let mut old = stopped(f);
    let mut next = old.open();
    let facts = next.facts();
    if begin {
        // The old startup order: the commit needs the bound writer.
        assert!(next.store.recover_native_streams(256).is_err());
        assert_eq!(next.facts(), facts);
    }
    next.bind();
    assert_eq!(
        next.store
            .recover_native_offer_cleanup(&RestartAbsent)
            .unwrap(),
        1
    );
    assert_eq!(next.store.recover_native_offers(256).unwrap(), 0);
    assert_eq!(
        next.store.recover_native_streams(256).unwrap(),
        u32::from(begin)
    );
    let counts = next.store.fence_unsettled_native_commands().unwrap();
    assert_eq!(counts.len(), usize::from(!begin), "{counts:?}");
    let state = if begin { "unknown" } else { "failed" };
    assert_eq!(next.state(&record).0, state);
    assert_eq!(
        next.problem(&record).as_deref(),
        (!begin).then_some("interrupted")
    );
    assert_eq!(
        next.facts(),
        facts + 2,
        "the offer and the stream, once each"
    );
    // No deadline of the old runtime is left to hide a live one.
    assert_eq!(next.store.next_native_recovery_deadline().unwrap(), None);
    old.close(next);
    let mut last = old.open();
    last.bind();
    assert_eq!(last.store.recover_native_streams(256).unwrap(), 0);
    assert!(last
        .store
        .fence_unsettled_native_commands()
        .unwrap()
        .is_empty());
    assert_eq!(last.state(&record).0, state);
    assert_eq!(last.facts(), facts + 2);
    if let Ok(proof) = last
        .store
        .admit_peer_authority(&stream, &AuthorityWait::new(Duration::from_secs(1)))
    {
        assert!(!matches!(
            last.store.begin_native_stream_with_peer(&old.key, &proof),
            Ok(Some(_))
        ));
    }
}

#[test]
fn restart_settles_a_begun_stream_as_unknown() {
    restart_settles_a_stream(true);
}

#[test]
fn restart_interrupts_a_stream_that_was_never_begun() {
    restart_settles_a_stream(false);
}

/// A settlement whose BEGIN lost to a Session journal turn is contention: it
/// parks on that turn and then records the original retirement.
#[tokio::test(flavor = "multi_thread")]
async fn a_settlement_refused_by_a_journal_turn_waits_for_that_turn() {
    let (f, _, request) = fixture();
    let (origin, attempt) = begun(&f, &request, None);
    drop(origin);
    let absent = Absent(
        attempt.runtime_connection_id().to_owned(),
        attempt.generation(),
    );
    let settle = |wake: &mut crate::NativeRecoveryWait| {
        f.store.settle_native_offer_cleanup_recovering(
            &attempt,
            &absent,
            &AuthorityWait::new(Duration::from_secs(1)),
            wake,
        )
    };
    let (entered, running) = std::sync::mpsc::channel();
    let (release, hold) = std::sync::mpsc::channel();
    let job = f
        .signal_writer
        .as_ref()
        .unwrap()
        .try_write(move |_| {
            entered.send(()).unwrap();
            hold.recv_timeout(Duration::from_secs(30)).unwrap();
            Ok(())
        })
        .unwrap();
    running.recv_timeout(Duration::from_secs(10)).unwrap();
    let mut wake = crate::NativeRecoveryWait::default();
    assert_eq!(settle(&mut wake).unwrap_err().code, "authority-busy");
    assert!(wake.blocked(), "the journal turn must leave its release");
    release.send(()).unwrap();
    assert!(job.wait().await.is_ok());
    tokio::time::timeout(Duration::from_secs(10), wake.released())
        .await
        .unwrap();
    settle(&mut wake).unwrap();
}
