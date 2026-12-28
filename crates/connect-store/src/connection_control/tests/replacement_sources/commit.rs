//! Controlled Store movement captures only; no Core/media IO is claimed here.
use super::*;
use super::{allocation::prepared_target_scene_scoped, custody::cancel};
use crate::{NativeMediaOrigin, NativeReplacementMediaOrigin, NativeReplacementStarted};
use connect_protocol::transitions::OperationState;
use std::sync::Arc;
mod continuation;
mod in_memory;
mod publication_sql;
mod scoped_handoff;
#[cfg(feature = "test-support")]
mod statement_budget;
mod writer_boundary;
struct Movement {
    f: Fixture,
    key: String,
    command: TransitionCommand,
    started: Arc<NativeReplacementStarted>,
    origin: Arc<NativeReplacementMediaOrigin>,
    sources: Vec<Arc<NativeMediaOrigin>>,
    target_request: crate::PeerAuthorityRequest,
}
fn fixture(ready: bool) -> Movement {
    fixture_scoped(ready, &[])
}
fn fixture_scoped(ready: bool, extra_operations: &[&str]) -> Movement {
    fixture_prepared(ready, prepared_target_scene_scoped(extra_operations))
}

#[test]
fn candidate_adoption_successor_recovery_never_reconstructs_old_offer_from_new_mapping() {
    let (f, key, command, prepared, request, sources, old) = super::candidate::prepared_scene();
    let m = fixture_prepared(true, (f, key, command, prepared, request, sources));
    let read =
        m.f.store
            .try_native_replacement_scene_write(&m.origin, &m.sources)
            .unwrap();
    let attempt =
        m.f.store
            .begin_native_replacement_commit(m.origin.clone(), &read)
            .unwrap();
    let expected = attempt.expected().unwrap();
    let observed = ready(&read, &expected);
    let captured = attempt.committed(expected, &observed).unwrap();
    drop(read);
    m.f.store
        .record_native_replacement_committed(&captured)
        .unwrap();
    let established =
        m.f.store
            .project_native_replacement_committed(&captured, &MetadataOnlyInstalled)
            .unwrap();
    let fresh_runtime = established.runtime_connection_id().to_owned();
    let path = m.f.store.path().to_owned();
    drop(m.f.store);
    let successor = Store::open_owned_for_test(&path, connect_protocol::Limits::default()).unwrap();
    struct Recovery(std::sync::Mutex<Vec<String>>);
    impl crate::NativeOfferRecoveryObservation for Recovery {
        fn observe_retired(
            &self,
            id: &str,
            generation: u64,
        ) -> connect_protocol::Result<crate::NativeOfferObservation> {
            self.0.lock().unwrap().push(id.into());
            Ok(crate::NativeOfferObservation::Retired {
                runtime_connection_id: id.into(),
                generation,
            })
        }
    }
    let observations = Recovery(Default::default());
    successor
        .recover_native_offer_cleanup(&observations)
        .unwrap();
    let ids = observations.0.lock().unwrap();
    assert!(!ids.contains(&fresh_runtime));
    assert!(!ids.iter().any(|id| id == old.runtime_connection_id()));
}
fn assert_resource_peer_dependencies(
    f: &Fixture,
    command: &TransitionCommand,
    request: &crate::PeerAuthorityRequest,
    proof: &crate::PeerAuthorityGuard,
) {
    let TransitionIntent::Replace {
        retained_connid, ..
    } = &command.intent
    else {
        panic!("replacement fixture requires an original Replace command")
    };
    let crate::PeerCommand::NativeConnectionOffer(target) = &request.command else {
        panic!("replacement fixture requires the actual signed target offer")
    };
    for (role, connection) in [
        ("original-source", command.connection_id.as_deref().unwrap()),
        ("original-retained", retained_connid.as_str()),
        ("signed-candidate", target.connection_id.as_str()),
    ] {
        let required =
            crate::AuthorityScope::connection(connection, crate::AuthorityMode::Read).unwrap();
        assert!(
            f.store.authority_covers(Store::peer_scopes(proof), &[required]),
            "signed replacement resource proof omitted exact {role} Connection Read before Allocate/Start"
        );
    }
}

// Fixture setup may defer the SAME metadata-only scene admission under one
// fixed budget. No begin/applied/record call is inside this retry boundary.
pub(super) fn fixture_scene_write_until(
    store: &Store,
    origin: &NativeReplacementMediaOrigin,
    sources: &[Arc<NativeMediaOrigin>],
    wait: &crate::AuthorityWait,
    mut observe_busy: Option<Box<dyn FnOnce()>>,
) -> crate::Result<crate::NativeReplacementSceneRead> {
    loop {
        wait.check()?;
        match store.try_native_replacement_scene_write(origin, sources) {
            Err(error) if error.code == "authority-busy" => {
                // Test-only observation runs AFTER the actual API refused and
                // released all SQL/file/role aliases; it supplies no refusal.
                if let Some(observe) = observe_busy.take() {
                    observe();
                }
                wait.pause()?;
            }
            Ok(read) => {
                // Metadata has no durable effect: release a late read rather
                // than starting a phase after the original setup budget.
                wait.check()?;
                return Ok(read);
            }
            Err(error) => return Err(error),
        }
    }
}

fn fixture_prepared(
    ready: bool,
    scene: (
        Fixture,
        String,
        TransitionCommand,
        crate::NativeReplacementPrepared,
        crate::PeerAuthorityRequest,
        Vec<Arc<NativeMediaOrigin>>,
    ),
) -> Movement {
    let (f, key, command, prepared, mut request, sources) = scene;
    let proof = f.admit(&request);
    assert_resource_peer_dependencies(&f, &command, &request, &proof);
    let (attempt, read) = f
        .store
        .begin_native_replacement_allocation_with_peer(&prepared, &request.credentials[0], &proof)
        .unwrap();
    let expected = attempt.expected_allocation().clone();
    let allocated = Arc::new(attempt.allocated(expected).unwrap());
    drop(read);
    drop(proof);
    f.store
        .record_native_replacement_allocated(&allocated)
        .unwrap();
    let crate::PeerCommand::NativeConnectionOffer(intent) = &mut request.command else {
        panic!()
    };
    intent.offer["replacement_preparation"]["profile"] = json!("connect-replacement-media-v1");
    let proof = f.admit(&request);
    assert_resource_peer_dependencies(&f, &command, &request, &proof);
    let read = f
        .store
        .native_replacement_start_read_with_peer(&allocated, &request.credentials[0], &proof)
        .unwrap();
    let (attempt, read, _start_origin) = f
        .store
        .begin_native_replacement_start_with_read(allocated, &request.credentials[0], &proof, read)
        .unwrap();
    let expected = attempt.expected_resources().clone();
    let started = Arc::new(attempt.started(expected).unwrap());
    drop(read);
    drop(proof);
    f.store.record_native_replacement_started(&started).unwrap();
    let origin = f
        .store
        .native_replacement_media_origin(started.clone())
        .unwrap();
    if ready {
        // Same existing fixture admission duration, pinned ONCE across all
        // three phases; production's per-call5ms and original expiries stay.
        let setup_wait = crate::AuthorityWait::new(std::time::Duration::from_secs(1));
        for phase in [
            crate::NativeReplacementMediaPhase::Attach,
            crate::NativeReplacementMediaPhase::Activate,
            crate::NativeReplacementMediaPhase::Readiness,
        ] {
            let read =
                fixture_scene_write_until(&f.store, &origin, &sources, &setup_wait, None).unwrap();
            let attempt = f
                .store
                .begin_native_replacement_media_phase(origin.clone(), phase, read.media())
                .unwrap();
            let expected = attempt.expected().unwrap();
            let capture = attempt.applied(expected).unwrap();
            drop(read);
            f.store
                .record_native_replacement_media_phase(&capture)
                .unwrap();
        }
    }
    Movement {
        f,
        key,
        command,
        started,
        origin,
        sources,
        target_request: request,
    }
}
// Deterministic actual holder: the first real Writer admission must defer;
// release only that exact source Read, then recover the SAME metadata call.
// The fixture-only one-shot observes an actual returned Busy, never a grant
// or injected failure; normal fixture setup passes None.
fn assert_fixture_scene_write_recovers_actual_read_deferral(m: &Movement) {
    let before = Store::inspect_snapshot(m.f.store.path()).unwrap();
    let held =
        m.f.store
            .try_native_media_read(&m.sources[0], None)
            .unwrap();
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(1));
    let (entered, ready) = std::sync::mpsc::sync_channel(1);
    let (release, resume) = std::sync::mpsc::sync_channel(1);
    let (actual_busy, pending, unchanged_while_busy, result) = std::thread::scope(|workers| {
        let worker = workers.spawn(|| {
            fixture_scene_write_until(
                &m.f.store,
                &m.origin,
                &m.sources,
                &wait,
                Some(Box::new(move || {
                    let _ = entered.send(());
                    let _ = resume.recv_timeout(std::time::Duration::from_secs(2));
                })),
            )
        });
        let actual_busy = ready.recv_timeout(std::time::Duration::from_secs(1)) == Ok(());
        let pending = !worker.is_finished();
        let unchanged = Store::inspect_snapshot(m.f.store.path()).unwrap() == before;
        drop(held);
        let _ = release.send(());
        (actual_busy, pending, unchanged, worker.join().unwrap())
    });
    // All actual holder/probe/worker ownership has ended before assertions.
    assert!(
        actual_busy && pending && unchanged_while_busy,
        "actual original Read must defer metadata with no DML before release"
    );
    let read = result.expect("same bounded scene admission must recover after exact Read release");
    assert!(read.current());
    drop(read);
    assert_eq!(
        Store::inspect_snapshot(m.f.store.path()).unwrap(),
        before,
        "metadata admission recovery performed DML"
    );
}

fn ready(
    read: &crate::NativeReplacementSceneRead,
    expected: &serde_json::Value,
) -> crate::NativeReadyObservation {
    let t = read.media().target();
    crate::NativeReadyObservation {
        private_consultation: None,
        handoff_preparation: false,
        conversation_id: t.connection.conversation_id.clone(),
        session_id: t.connection.session_id.clone(),
        runtime_connection_id: t.runtime_connection_id.clone(),
        participant_id: t.connection.participant_id.clone(),
        membership_epoch: t.connection.membership_epoch,
        endpoint_id: t.connection.endpoint_id.clone(),
        device_id: t.device_id.clone(),
        generation: t.connection.generation,
        stream_revision: 3,
        participant_revision: expected["participant_revision"].as_u64().unwrap(),
        streams: t.offer["streams_offered"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["id"].as_str().unwrap().into())
            .collect(),
    }
}

#[test]
fn replacement_established_stream_commands_use_candidate_parent_and_independent_target_permission()
{
    use connect_protocol::native_streams::{Command, Intent};
    for granted in [false, true] {
        let m = fixture_scoped(true, if granted { &["stream.subscribe"] } else { &[] });
        let read =
            m.f.store
                .try_native_replacement_scene_write(&m.origin, &m.sources)
                .unwrap();
        let attempt =
            m.f.store
                .begin_native_replacement_commit(m.origin.clone(), &read)
                .unwrap();
        let expected = attempt.expected().unwrap();
        let observed = ready(&read, &expected);
        let capture = attempt.committed(expected, &observed).unwrap();
        drop(read);
        m.f.store
            .record_native_replacement_committed(&capture)
            .unwrap();
        let origin =
            m.f.store
                .project_native_replacement_committed(&capture, &MetadataOnlyInstalled)
                .unwrap();
        let mut request = m.target_request.clone();
        request.command = crate::PeerCommand::NativeStream(Intent {
            operation_id: "select-after-movement".into(),
            conversation_id: m.f.cid.clone(),
            session_id: "session".into(),
            connection_id: origin.connection_id().into(),
            expected_revision: Some(3),
            by_participant: None,
            command: Command::Subscribe,
            payload: json!({"subscriptions":[{"from_participant":m.f.pids[1],"kinds":["audio"]}]}),
        });
        let admin = m.f.store.revalidate(&m.f.admin).unwrap();
        m.f.store.revoke(&admin, &m.key).unwrap();
        m.f.store.revoke(&admin, &m.f.keys[0]).unwrap();
        let admitted = m.f.store.admit_peer_authority(
            &request,
            &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
        );
        if !granted {
            assert!(admitted.is_err());
            continue;
        }
        let proof = admitted.unwrap();
        let projected =
            m.f.store
                .project_native_stream_with_peer(&request.credentials[0], &proof)
                .unwrap();
        assert_eq!(projected.parent_record_id, origin.offer_record_id());
        assert_eq!(
            projected.connection.connection.connection_id,
            origin.connection_id()
        );
        assert_eq!(projected.connection.connection.generation, 2);
        assert_eq!(projected.stream_revision, 3);
        let accepted =
            m.f.store
                .accept_native_stream_with_peer(&request.credentials[0], &proof)
                .unwrap();
        assert_eq!(
            accepted.connection_id.as_deref(),
            Some(origin.connection_id())
        );
        assert_eq!(accepted.state, OperationState::Accepted);
        assert_eq!(m.f.count("native_stream_operations"), 1);
        assert!(m
            .f
            .store
            .try_native_media_read(&origin, Some(&m.sources[1]))
            .unwrap()
            .permits_subscriptions());
    }
}

#[test]
fn replacement_scene_pairs_use_independent_candidate_and_existing_receiver_permissions() {
    for granted in [false, true] {
        let m = fixture_scoped(true, if granted { &["stream.subscribe"] } else { &[] });
        let read =
            m.f.store
                .try_native_replacement_scene_read(&m.origin, &m.sources)
                .unwrap();
        let candidate = &read.media().target().runtime_connection_id;
        let remote = m.sources[1].runtime_connection_id();
        let receive = read.existing(candidate, Some(remote)).unwrap();
        assert_eq!(receive.permits_subscriptions(), granted);
        assert_eq!(receive.target().runtime_connection_id, *candidate);
        assert_eq!(receive.source().unwrap().runtime_connection_id, remote);
        let other = read.existing(remote, Some(candidate)).unwrap();
        assert_eq!(other.source().unwrap().runtime_connection_id, *candidate);
        assert_eq!(
            other.permits_subscriptions(),
            read.existing(remote, None).unwrap().permits_subscriptions()
        );
        assert!(read
            .existing(candidate, Some(m.sources[0].runtime_connection_id()))
            .is_none());
        assert_eq!(m.f.count("connections"), 2);
    }
}

mod activation;

// These fixtures verify Store projections only; no Service installation is claimed.
struct MetadataOnlyInstalled;
impl crate::NativeReplacementInstallationObservation for MetadataOnlyInstalled {
    fn hold_installed(
        &self,
        _: &crate::NativeReplacementActivation,
    ) -> crate::Result<Option<Box<dyn crate::NativeReplacementInstallationGuard + '_>>> {
        Ok(Some(Box::new(MetadataOnlyInstallationGuard)))
    }
}

mod activation_barrier;
mod diagnostics;
mod not_submitted;
mod terminal_retirement;
mod transaction_diagnostics;

struct MetadataOnlyInstallationGuard;
impl crate::NativeReplacementInstallationGuard for MetadataOnlyInstallationGuard {
    fn publish(&self, commit: Box<dyn FnOnce() -> crate::Result<()> + '_>) -> crate::Result<()> {
        commit()
    }
}

mod private_successor;

mod scene_unary;

mod snapshot_binding;

mod positive_capture;
