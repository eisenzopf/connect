//! Controlled journal captures; physical movement is qualified by production fixtures.
use super::*;
use crate::changed_rows::Changed as _;
mod return_lineage;
mod signal;
// Ordinary controlled mutation uses actual coordinated scopes and the bound
// SQL Unit. Extra keys name independent carrier principals; original fixture
// keys remain included after membership/permission withdrawal. No test grant
// or immutable-trigger bypass is introduced.
fn fixture_change<'a>(
    f: &'a Fixture,
    extra_keys: &[&str],
) -> crate::installation_ownership::ConnectionGuard<'a> {
    let scopes = {
        let c = f.store.connection().unwrap();
        let mut scopes = crate::authority_admission::conversation_scopes(
            &c,
            &f.cid,
            crate::AuthorityMode::Write,
        )
        .unwrap();
        for key in f
            .keys
            .iter()
            .map(String::as_str)
            .chain(extra_keys.iter().copied())
        {
            let identity: String = c
                .query_row(
                    "SELECT identity_id FROM credentials WHERE id=?1",
                    [key],
                    |r| r.get(0),
                )
                .unwrap();
            scopes.push(
                crate::AuthorityScope::identity(&identity, crate::AuthorityMode::Write).unwrap(),
            );
        }
        scopes
    };
    let writer = f.store.try_acquire_authority(&scopes).unwrap();
    f.store.connection_with_authority(&writer).unwrap()
}
// Match the existing Service pre-reservation contract without replaying a
// successful begin. Only the exact authority deadline failure is retryable at
// begin: it occurs before primary SQL acquisition and any phase DML.
fn begin_fixture_phase(
    f: &Fixture,
    resources: &Arc<crate::TelephoneReplacementResourcesCapture>,
    sources: &[Arc<crate::NativeMediaOrigin>],
    phase: Step,
    mut admission_missed: impl FnMut(i64),
) -> crate::Result<Arc<crate::TelephoneReplacementPhaseAttempt>> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    let mut original_until = i64::MAX;
    loop {
        if std::time::Instant::now() >= deadline || crate::now() >= original_until {
            return Err(crate::Error::new(
                "authority-busy",
                "Fixture phase admission deadline",
            ));
        }
        let read = match f
            .store
            .try_telephone_replacement_scene_read(resources.clone(), sources)
        {
            Ok(read) => read,
            Err(error) if error.code == "authority-busy" => {
                std::thread::sleep(std::time::Duration::from_millis(1));
                continue;
            }
            Err(error) => return Err(error),
        };
        original_until = original_until.min(read.expires_at());
        let wait = crate::AuthorityWait::new(
            deadline.saturating_duration_since(std::time::Instant::now()),
        );
        match f.store.try_begin_telephone_replacement_phase_with_wait(
            read,
            phase,
            original_until,
            &wait,
        ) {
            Ok(Some(attempt)) => return Ok(attempt),
            Ok(None) => {
                admission_missed(original_until);
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            Err(error) => return Err(error),
        }
    }
}

fn prepared(
    f: &Fixture,
    origin: &NativeReplacementOrigin,
    sources: &[Arc<crate::NativeMediaOrigin>],
    key: &str,
) -> Arc<crate::TelephoneReplacementResourcesCapture> {
    let resources = captured(f, origin, sources, key);
    for phase in [Step::Attach, Step::Activate, Step::Readiness] {
        let a = begin_fixture_phase(f, &resources, sources, phase.clone(), |_| {}).unwrap();
        let read = f
            .store
            .try_telephone_replacement_phase_attempt_read(a.clone())
            .unwrap();
        let name = match phase {
            Step::Attach => "attach",
            Step::Activate => "activate",
            Step::Readiness => "readiness",
        };
        let mut capture = a.applied(observation(&read, name)).unwrap();
        if phase == Step::Activate {
            let mut revisions = std::collections::BTreeMap::new();
            for source in sources {
                let before:u64=f.store.connection().unwrap().query_row("SELECT json_extract(readiness_json,'$.stream_revision') FROM connections WHERE id=?1",[source.connection_id()],|r|r.get(0)).unwrap();
                revisions.insert(source.runtime_connection_id().into(), (before, before));
            }
            revisions.insert(
                read.audio().candidate.clone(),
                (
                    read.audio().stream_revision,
                    read.audio().stream_revision + 1,
                ),
            );
            let mut changed_peer = revisions.clone();
            changed_peer
                .get_mut(sources[0].runtime_connection_id())
                .unwrap()
                .1 += 1;
            assert_eq!(
                read.capture_candidate_only_activation_revisions(changed_peer)
                    .unwrap_err()
                    .code,
                "conflict"
            );
            capture = capture
                .with_audience(
                    read.capture_candidate_only_activation_revisions(revisions)
                        .unwrap(),
                )
                .unwrap();
        }
        drop(read);
        f.store
            .record_telephone_replacement_phase(&capture)
            .unwrap();
    }
    resources
}

fn attempt(
    f: &Fixture,
    origin: &NativeReplacementOrigin,
    sources: &[Arc<crate::NativeMediaOrigin>],
    key: &str,
) -> (
    Arc<crate::TelephoneReplacementCommitAttempt>,
    crate::TelephoneReplacementCommitted,
) {
    let resources = prepared(f, origin, sources, key);
    let read = f
        .store
        .try_telephone_replacement_scene_read(resources, sources)
        .unwrap();
    let (a, read) = f.store.begin_telephone_replacement_commit(read).unwrap();
    let mut revisions = std::collections::BTreeMap::new();
    for source in sources {
        let before:u64=f.store.connection().unwrap().query_row("SELECT json_extract(readiness_json,'$.stream_revision') FROM connections WHERE id=?1",[source.connection_id()],|r|r.get(0)).unwrap();
        revisions.insert(source.runtime_connection_id().into(), before + 1);
    }
    revisions.insert(read.audio().candidate.clone(), 4);
    let mut actual = a.snapshot().expected_movement.clone();
    assert!(actual["confirmation"]["reference"].is_string());
    assert!(!actual.to_string().contains("42#"));
    actual["confirmation"] = serde_json::json!({"type":"answered-dtmf","digits":"42#"});
    let capture = a
        .committed(
            actual,
            &a.snapshot().media.stream_id,
            4,
            read.capture_commit_revisions(revisions).unwrap(),
        )
        .unwrap();
    assert_eq!(
        f.store
            .begin_telephone_replacement_commit(read)
            .unwrap_err()
            .code,
        "reconciliation-required"
    );
    (a, capture)
}

struct Absent {
    id: String,
    generation: u64,
}
impl crate::TelephoneConnectionRuntimeObservation for Absent {
    fn observe_absent(&self, id: &str, generation: u64) -> Result<()> {
        if self.id == id && self.generation == generation {
            Ok(())
        } else {
            Err(Error::forbidden())
        }
    }
}

#[test]
fn telephone_established_pair_requires_independent_named_subscribe_and_both_recipient_ceilings() {
    let (f, origin, sources, _, key) = setup_runtime(true);
    let (_, capture) = attempt(&f, &origin, &sources, &key);
    f.store
        .record_telephone_replacement_committed(&capture)
        .unwrap();
    let established = f
        .store
        .project_telephone_replacement_committed(&capture)
        .unwrap();
    let pair = f
        .store
        .try_telephone_native_media_read(established.clone(), sources[1].clone())
        .unwrap();
    assert!(pair.current());
    assert!(pair.permits_telephone_receive());
    let native_permission = pair.native().permits_subscriptions();
    assert_eq!(pair.permits_native_receive(), native_permission);
    let logical = pair.telephone().member().identity_id.clone();
    drop(pair);
    fixture_change(&f, &[&key])
        .execute(
            "UPDATE credentials SET operations='[\"sip_dial\"]' WHERE id=?1",
            [&key],
        )
        .changed();
    let pair = f
        .store
        .try_telephone_native_media_read(established.clone(), sources[1].clone())
        .unwrap();
    assert!(!pair.permits_telephone_receive());
    assert_eq!(pair.permits_native_receive(), native_permission);
    drop(pair);
    fixture_change(&f, &[&key])
        .execute(
            "UPDATE credentials SET recipients=?2 WHERE id=?1",
            params![key, json!([logical]).to_string()],
        )
        .changed();
    assert!(f
        .store
        .try_telephone_media_read(established.clone())
        .unwrap()
        .current());
    assert!(f
        .store
        .try_telephone_native_media_read(established.clone(), sources[1].clone())
        .is_err());
    fixture_change(&f, &[&key])
        .execute(
            "UPDATE credentials SET recipients='[\"*\"]' WHERE id=?1",
            [&key],
        )
        .changed();
    let native_actor = {
        let c = f.store.connection().unwrap();
        f.store.native_media_route_actor(&c, &sources[1]).unwrap()
    };
    fixture_change(&f, &[&native_actor.credential_id])
        .execute(
            "UPDATE credentials SET recipients='[]' WHERE id=?1",
            [&native_actor.credential_id],
        )
        .changed();
    assert!(f
        .store
        .try_telephone_native_media_read(established, sources[1].clone())
        .is_err());
}

fn native_selection(
    f: &Fixture,
    source: &crate::NativeMediaOrigin,
    operation: &str,
) -> crate::PeerAuthorityRequest {
    // Reuse the actual already-enrolled Device/key facts from ready(1).
    // Calling native_request_for again would provision a different public key.
    let mut request = crate::PeerAuthorityRequest {
        credentials: vec![f.keys[1].clone()],
        device: crate::PeerDeviceClaim {
            id: "device-1".into(),
            kind: "desktop".into(),
            platform: "isolated-store-fixture".into(),
        },
        key_id: "native-key-1".into(),
        algorithm: "EdDSA".into(),
        command: crate::PeerCommand::Binding,
    };
    let revision = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT json_extract(readiness_json,'$.stream_revision') FROM connections WHERE id=?1",
            [source.connection_id()],
            |r| r.get(0),
        )
        .unwrap();
    request.command = crate::PeerCommand::NativeStream(connect_protocol::native_streams::Intent {
        operation_id: operation.into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: source.connection_id().into(),
        expected_revision: Some(revision),
        by_participant: None,
        command: connect_protocol::native_streams::Command::Subscribe,
        payload: json!({"subscriptions":[{"from_participant":f.pids[0],"kinds":["audio"]}]}),
    });
    request
}
fn grant_native_subscription(f: &Fixture) {
    fixture_change(f, &[]).execute("UPDATE credentials SET operations=json_insert(operations,'$[#]','stream.subscribe') WHERE id=?1",[&f.keys[1]]).changed();
}
#[test]
fn telephone_stream_pair_uses_exact_signed_attempt_and_independent_receive_permissions() {
    let (f, origin, sources, _, key) = setup_runtime(true);
    let (_, capture) = attempt(&f, &origin, &sources, &key);
    f.store
        .record_telephone_replacement_committed(&capture)
        .unwrap();
    let telephone = f
        .store
        .project_telephone_replacement_committed(&capture)
        .unwrap();
    grant_native_subscription(&f);
    fixture_change(&f, &[&key])
        .execute(
            "UPDATE credentials SET operations='[\"sip_dial\"]' WHERE id=?1",
            [&key],
        )
        .changed();
    let request = native_selection(&f, &sources[1], "select-actual-telephone");
    let proof = f.admit(&request);
    f.store
        .accept_native_stream_with_peer(&f.keys[1], &proof)
        .unwrap();
    let (lease, _) = f
        .store
        .begin_native_stream_with_peer(&f.keys[1], &proof)
        .unwrap()
        .unwrap();
    let pair = f
        .store
        .telephone_native_stream_read_with_peer(telephone.clone(), &sources[1], &proof, &lease)
        .unwrap();
    assert!(pair.current() && pair.permits_native_receive());
    assert!(!pair.permits_telephone_receive());
    assert_eq!(
        pair.telephone().snapshot().runtime_connection_id,
        telephone.snapshot().runtime_connection_id
    );
    drop(pair);
    let other = native_selection(&f, &sources[1], "another-stream-intent");
    let other_proof = f.admit(&other);
    assert_eq!(
        f.store
            .telephone_native_stream_read_with_peer(telephone, &sources[1], &other_proof, &lease)
            .unwrap_err()
            .code,
        "forbidden"
    );
}

#[test]
fn telephone_source_native_replacement_uses_independent_current_origin_and_generation_three() {
    let (f, origin, sources, _, route) = setup_runtime(true);
    let (_, capture) = attempt(&f, &origin, &sources, &route);
    f.store
        .record_telephone_replacement_committed(&capture)
        .unwrap();
    let phone = f
        .store
        .project_telephone_replacement_committed(&capture)
        .unwrap();
    assert_eq!(
        f.store
            .record_telephone_replacement_committed(&capture)
            .unwrap()
            .state,
        OperationState::Completed
    );
    let operator = crate::connection_control::tests::replacement_sources::key(&f);
    let target = crate::connection_control::tests::replacement_sources::endpoint(
        &f,
        vec!["audio".into()],
        "telephone-return",
    );
    let topology: u64 = f.topology_revision("session");
    let command = TransitionCommand {
        operation_id: "telephone-return-native".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(phone.snapshot().connection_id.clone()),
        expected_revision: topology,
        intent: TransitionIntent::Replace {
            endpoint_id: Some(target.clone()),
            candidate_connid: None,
            retained_connid: sources[1].connection_id().into(),
            video: None,
        },
        payload_extensions: Default::default(),
    };
    f.store
        .admit_transition_command(&operator, command.clone())
        .unwrap();
    let next = f
        .store
        .native_replacement_origin(&operator, command)
        .unwrap();
    let old = caller(&f, &origin);
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &old).unwrap();
    f.store.revoke(&admin, &f.keys[0]).unwrap();
    let source = crate::NativeReplacementSourceOrigin::Telephone(phone.clone());
    let read = f
        .store
        .try_native_replacement_preparation_read(&next, &source, &sources[1])
        .unwrap();
    assert!(read.current());
    assert!(read.source().native().is_none());
    assert!(read.source().telephone().is_some());
    assert_eq!(
        read.source().session().actor.identity_id,
        phone.snapshot().identity_id
    );
    assert_ne!(
        read.source().telephone().unwrap().route_actor().identity_id,
        read.source().session().actor.identity_id
    );
    assert_eq!(read.context().source_generation, 2);
    assert_eq!(read.context().target_transport, EndpointTransport::Quic);
    assert_eq!(read.context().target_endpoint_id, target);
    let lease = f
        .store
        .prepare_native_replacement(
            read,
            crate::ReplacementPreparationRequest {
                candidate_connection_id: "return-native-next".into(),
                participant_revision: 2,
                timeout_seconds: 30,
                telephone_policy: None,
                confirmation: crate::ReplacementConfirmation::MediaOnly,
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(lease.plan().unwrap()["generation"], 3);
    let read = f
        .store
        .native_replacement_preparation_attempt_read(&lease)
        .unwrap();
    assert!(read.current());
    assert!(read.source().telephone().is_some());
    drop(read);
    // The retired native origin cannot be substituted for the current SIP source.
    assert!(f
        .store
        .try_native_replacement_preparation_read(
            &next,
            &crate::NativeReplacementSourceOrigin::Native(sources[0].clone()),
            &sources[1]
        )
        .is_err());
    // Qualify the exact signed target interval, including an independent route
    // writer queued after intake. No nested source read may barge behind it.
    let read = f
        .store
        .native_replacement_preparation_attempt_read(&lease)
        .unwrap();
    let (attempt, read) = f
        .store
        .begin_native_replacement_preparation(&lease, read)
        .unwrap();
    let receipt = attempt
        .prepared(lease.plan().unwrap()["expected_preparation"].clone())
        .unwrap();
    drop(read);
    f.store
        .record_native_replacement_prepared(&receipt)
        .unwrap();
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    use ring::signature::{Ed25519KeyPair, KeyPair};
    let identity = f.store.revalidate(&operator).unwrap().identity_id;
    let target_key = f
        .store
        .issue(
            &identity,
            Scope::collaboration(vec!["*".into()]),
            crate::now() + 600,
        )
        .unwrap();
    let bytes = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let pair = Ed25519KeyPair::from_pkcs8(bytes.as_ref()).unwrap();
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::SigningKey {
                operation_id: "telephone-return-signing-key".into(),
                identity_id: identity,
                credential_id: target_key.id.clone(),
                device_id: "device-telephone-return".into(),
                key_id: "telephone-return-key".into(),
                algorithm: SigningAlgorithm::EdDSA,
                public_key: URL_SAFE_NO_PAD.encode(pair.public_key().as_ref()),
                not_before: crate::now() - 1,
                expires_at: crate::now() + 600,
                expected_revision: None,
            },
        )
        .unwrap();
    let mut intent = f.request(0, "telephone-return-target").intent;
    intent.operation_id = next.request().operation_id.clone();
    intent.connection_id = "return-native-next".into();
    intent.offer["replacement_preparation"] = json!({"profile":"connect-replacement-preparation-v1","operation_record_id":next.record_id()});
    let request = crate::PeerAuthorityRequest {
        credentials: vec![target_key.id.clone()],
        device: crate::PeerDeviceClaim {
            id: "device-telephone-return".into(),
            kind: "desktop".into(),
            platform: "isolated-store-fixture".into(),
        },
        key_id: "telephone-return-key".into(),
        algorithm: "EdDSA".into(),
        command: crate::PeerCommand::NativeConnectionOffer(intent),
    };
    let proof = f.admit(&request);
    let owner = phone.snapshot().route_owner_id.clone();
    let write = crate::AuthorityScope::identity(&owner, crate::AuthorityMode::Write).unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    std::thread::scope(|threads| {
        let writer = threads.spawn(|| f.store.revoke(&admin, &route));
        crate::authority_fences::test_wait_for_writer(&f.store, &write);
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
        let read = f
            .store
            .native_replacement_allocation_read_with_peer(&receipt, &target_key.id, &proof)
            .unwrap();
        assert!(read.current());
        assert!(read.source().source().telephone().is_some());
        assert_eq!(read.source().context().source_generation, 2);
        drop(read);
        drop(proof);
        writer.join().unwrap().unwrap();
    });
    assert!(f
        .store
        .try_native_replacement_preparation_read(&next, &source, &sources[1])
        .is_err());
    assert!(f
        .store
        .native_replacement_preparation_attempt_read(&lease)
        .is_err());
    assert_eq!(f.store.connection().unwrap().query_row("SELECT count(*) FROM native_replacement_steps WHERE operation_record_id=?1 AND phase='allocate' AND started=1",[next.record_id()],|r|r.get::<_,u64>(0)).unwrap(),0);
}

// Controlled Store grants only; actual roles/audio are exercised by the public
// configured SIP/native server fixture.
fn mixed_role_sources() -> (
    Fixture,
    Vec<Arc<crate::NativeMediaOrigin>>,
    Arc<crate::TelephoneMediaOrigin>,
    String,
) {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    use ring::signature::{Ed25519KeyPair, KeyPair};
    let (f, origin, mut sources, _, route) = setup_runtime(true);
    crate::connection_control::tests::replacement_sources::endpoint(
        &f,
        vec!["audio".into()],
        "role-extra",
    );
    let identity = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let bytes = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let pair = Ed25519KeyPair::from_pkcs8(bytes.as_ref()).unwrap();
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::SigningKey {
                operation_id: "role-extra-key".into(),
                identity_id: identity,
                credential_id: f.keys[0].clone(),
                device_id: "device-role-extra".into(),
                key_id: "role-extra-key".into(),
                algorithm: SigningAlgorithm::EdDSA,
                public_key: URL_SAFE_NO_PAD.encode(pair.public_key().as_ref()),
                not_before: crate::now() - 1,
                expires_at: crate::now() + 600,
                expected_revision: None,
            },
        )
        .unwrap();
    let request = crate::PeerAuthorityRequest {
        credentials: vec![f.keys[0].clone()],
        device: crate::PeerDeviceClaim {
            id: "device-role-extra".into(),
            kind: "desktop".into(),
            platform: "isolated-store-fixture".into(),
        },
        key_id: "role-extra-key".into(),
        algorithm: "EdDSA".into(),
        command: crate::PeerCommand::NativeConnectionOffer(f.request(0, "role-extra").intent),
    };
    let extra = crate::connection_control::tests::consultation_reads::ready_request(&f, 0, request);
    sources.push(extra.clone());
    let (_, capture) = attempt(&f, &origin, &sources, &route);
    f.store
        .record_telephone_replacement_committed(&capture)
        .unwrap();
    let phone = f
        .store
        .project_telephone_replacement_committed(&capture)
        .unwrap();
    f.store
        .record_telephone_replacement_committed(&capture)
        .unwrap();
    (f, vec![extra], phone, route)
}

mod control_chain;

mod final_admission;
