//! Store phase tests use controlled captures; no actual target allocation/IO.
use super::custody::*;
use super::*;
use crate::{NativeReplacementPrepared, PeerAuthorityRequest};
mod resource_begin;
mod stopped;
use connect_protocol::transitions::OperationState;

pub(super) fn prepared_target_scene() -> (
    Fixture,
    String,
    TransitionCommand,
    NativeReplacementPrepared,
    PeerAuthorityRequest,
    Vec<std::sync::Arc<crate::NativeMediaOrigin>>,
) {
    prepared_target_scene_scoped(&[])
}
pub(super) fn prepared_target_scene_scoped(
    extra_operations: &[&str],
) -> (
    Fixture,
    String,
    TransitionCommand,
    NativeReplacementPrepared,
    PeerAuthorityRequest,
    Vec<std::sync::Arc<crate::NativeMediaOrigin>>,
) {
    prepared_target_with_capabilities(extra_operations, vec!["audio".into()])
}
pub(super) fn prepared_target_with_capabilities(
    extra_operations: &[&str],
    capabilities: Vec<String>,
) -> (
    Fixture,
    String,
    TransitionCommand,
    NativeReplacementPrepared,
    PeerAuthorityRequest,
    Vec<std::sync::Arc<crate::NativeMediaOrigin>>,
) {
    prepared_target_for_scene(extra_operations, setup_with_capabilities(capabilities))
}
pub(super) fn prepared_target_for_scene(
    extra_operations: &[&str],
    scene: (
        Fixture,
        String,
        TransitionCommand,
        crate::NativeReplacementOrigin,
        Vec<std::sync::Arc<crate::NativeMediaOrigin>>,
    ),
) -> (
    Fixture,
    String,
    TransitionCommand,
    NativeReplacementPrepared,
    PeerAuthorityRequest,
    Vec<std::sync::Arc<crate::NativeMediaOrigin>>,
) {
    prepared_target_for_scene_named(extra_operations, scene, "replacement")
}
pub(super) fn prepared_target_for_scene_named(
    extra_operations: &[&str],
    scene: (
        Fixture,
        String,
        TransitionCommand,
        crate::NativeReplacementOrigin,
        Vec<std::sync::Arc<crate::NativeMediaOrigin>>,
    ),
    label: &str,
) -> (
    Fixture,
    String,
    TransitionCommand,
    NativeReplacementPrepared,
    PeerAuthorityRequest,
    Vec<std::sync::Arc<crate::NativeMediaOrigin>>,
) {
    prepared_target_for_scene_named_with_timeout(extra_operations, scene, label, None)
}
pub(super) fn prepared_target_for_scene_named_with_timeout(
    extra_operations: &[&str],
    scene: (
        Fixture,
        String,
        TransitionCommand,
        crate::NativeReplacementOrigin,
        Vec<std::sync::Arc<crate::NativeMediaOrigin>>,
    ),
    label: &str,
    timeout_seconds: Option<u32>,
) -> (
    Fixture,
    String,
    TransitionCommand,
    NativeReplacementPrepared,
    PeerAuthorityRequest,
    Vec<std::sync::Arc<crate::NativeMediaOrigin>>,
) {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    use ring::signature::{Ed25519KeyPair, KeyPair};
    let (f, key, command, origin, sources) = scene;
    let context = f.store.native_replacement_context(&origin).unwrap();
    let read = f
        .store
        .try_native_replacement_preparation_read(
            &origin,
            &crate::NativeReplacementSourceOrigin::Native(sources[0].clone()),
            &sources[1],
        )
        .unwrap();
    let mut requested = request();
    if let Some(timeout_seconds) = timeout_seconds {
        requested.timeout_seconds = timeout_seconds;
    }
    requested.candidate_connection_id = format!("{label}-next");
    requested.participant_revision=f.store.connection().unwrap().query_row("SELECT json_extract(readiness_json,'$.participant_revision') FROM connections WHERE id=?1",[sources[0].connection_id()],|r|r.get::<_,Option<u64>>(0)).unwrap().unwrap_or(1);
    let lease = f
        .store
        .prepare_native_replacement(read, requested)
        .unwrap()
        .unwrap();
    let plan = lease.plan().unwrap();
    let observation = plan["expected_preparation"].clone();
    let receipt = begin(&f, lease).prepared(observation).unwrap();
    f.store
        .record_native_replacement_prepared(&receipt)
        .unwrap();
    let identity = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let mut target_scope = Scope::collaboration(vec!["*".into()]);
    target_scope
        .operations
        .extend(extra_operations.iter().map(|s| (*s).to_owned()));
    let target = f
        .store
        .issue(&identity, target_scope, crate::now() + 600)
        .unwrap();
    let bytes = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let pair = Ed25519KeyPair::from_pkcs8(bytes.as_ref()).unwrap();
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::SigningKey {
                operation_id: format!("{label}-target-key"),
                identity_id: identity,
                credential_id: target.id.clone(),
                device_id: context.target_device_id.clone(),
                key_id: format!("{label}-key"),
                algorithm: SigningAlgorithm::EdDSA,
                public_key: URL_SAFE_NO_PAD.encode(pair.public_key().as_ref()),
                not_before: crate::now() - 1,
                expires_at: crate::now() + 600,
                expected_revision: None,
            },
        )
        .unwrap();
    let mut intent = f.request(0, "replacement-target").intent;
    intent.operation_id = command.operation_id.clone();
    intent.connection_id = plan["candidate_connection_id"].as_str().unwrap().into();
    intent.offer["replacement_preparation"] = json!({"profile":"connect-replacement-preparation-v1","operation_record_id":origin.record_id()});
    let request = PeerAuthorityRequest {
        credentials: vec![target.id],
        device: crate::PeerDeviceClaim {
            id: context.target_device_id,
            kind: "desktop".into(),
            platform: "isolated-store-fixture".into(),
        },
        key_id: format!("{label}-key"),
        algorithm: "EdDSA".into(),
        command: crate::PeerCommand::NativeConnectionOffer(intent),
    };
    (f, key, command, receipt, request, sources)
}

struct Gone {
    runtime: String,
    generation: u64,
}
impl crate::NativeOfferRuntimeObservation for Gone {
    fn observe(&self) -> Result<crate::NativeOfferObservation> {
        Ok(crate::NativeOfferObservation::Retired {
            runtime_connection_id: self.runtime.clone(),
            generation: self.generation,
        })
    }
}

#[test]
fn replacement_target_rejects_non_duplex_audio_unsupported_media_and_unprovisioned_video_without_effects(
) {
    for change in [
        "missing-audio",
        "two-audio",
        "one-way",
        "unprovisioned-data",
        "screen",
        "unprovisioned-video",
    ] {
        let caps = if change == "unprovisioned-video" {
            vec!["audio".into()]
        } else {
            vec!["audio".into(), "video".into()]
        };
        let (f, _, _, prepared, mut request, _) = prepared_target_with_capabilities(&[], caps);
        let crate::PeerCommand::NativeConnectionOffer(intent) = &mut request.command else {
            panic!()
        };
        let streams = intent.offer["streams_offered"].as_array_mut().unwrap();
        match change {
            "missing-audio" => streams[0] = json!({"id":"camera", "kind":"video", "direction":"sendrecv", "codec_preferences":["vp8"]}),
            "two-audio" => {let mut extra=streams[0].clone();extra["id"]=json!("other-audio");streams.push(extra);},
            "one-way" => streams[0]["direction"] = json!("sendonly"),
            "unprovisioned-data" => streams.push(json!({"id":"reliable-data", "kind":"data", "direction":"sendrecv", "codec_preferences":["binary"]})),
            "unprovisioned-video" => streams.push(json!({"id":"camera", "kind":"video", "direction":"sendrecv", "codec_preferences":["vp8"]})),
            kind => streams.push(json!({"id":"extra", "kind":kind, "direction":"sendrecv", "codec_preferences":["binary"]})),
        }
        if let Ok(proof) = f.store.admit_peer_authority(
            &request,
            &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
        ) {
            assert!(
                f.store
                    .begin_native_replacement_allocation_with_peer(
                        &prepared,
                        &request.credentials[0],
                        &proof
                    )
                    .is_err(),
                "{change}"
            );
        }
        assert_eq!(f.setup_steps(), 1, "{change}");
        assert_eq!(f.count("connections"), 2, "{change}");
    }
}

pub(super) fn call_while_primary_held<T: Send>(
    f: &Fixture,
    call: impl FnOnce() -> Result<T> + Send,
) -> (bool, Result<T>) {
    std::thread::scope(|scope| {
        let sql = f.store.connection().unwrap();
        let (sent, received) = std::sync::mpsc::channel();
        let worker = scope.spawn(move || sent.send(call()).unwrap());
        let first = received
            .recv_timeout(std::time::Duration::from_secs(1))
            .ok();
        let immediate = first.is_some();
        drop(sql);
        let result = first.unwrap_or_else(|| {
            received
                .recv_timeout(std::time::Duration::from_secs(3))
                .unwrap()
        });
        worker.join().unwrap();
        (immediate, result)
    })
}

pub(super) fn positive_resource_preserves_old_source(
    store: &std::sync::Arc<Store>,
    source: &std::sync::Arc<crate::NativeMediaOrigin>,
    provider: &str,
    record: impl Fn() -> crate::Result<connect_protocol::transitions::OperationRecord>,
) {
    use std::time::{Duration, Instant};
    let mut watcher = store.start_media_authorization_watcher().unwrap();
    let weak = std::sync::Arc::downgrade(store);
    let original = source.clone();
    let snapshot = store
        .register_native_media_snapshot_for(source, None, move || {
            weak.upgrade()
                .ok_or_else(crate::Error::forbidden)?
                .try_native_media_read(&original, None)
        })
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    let live = loop {
        match snapshot.admit() {
            Ok(io) => break io,
            Err(error) if error.code == "authority-busy" && Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(1))
            }
            Err(error) => panic!("original old source publication setup refused: {error}"),
        }
    };
    let stamp = live.snapshot_stamp().unwrap();
    let epoch = live.packet_epoch().unwrap();
    // Preserve a queued packet epoch, not an active IO reader that would
    // prevent the old Writer from confirming the same immutable capture.
    drop(live);
    let first = record();
    let first_epoch = epoch.current();
    let original_io = snapshot.admit_original(stamp).ok();
    let before_replay = Store::inspect_snapshot(store.path()).unwrap();
    let repeated = record();
    let replay_epoch = epoch.current() && original_io.as_ref().is_some_and(|io| io.current());
    drop(original_io);
    let after_replay = Store::inspect_snapshot(store.path()).unwrap();
    drop(snapshot);
    watcher.shutdown().unwrap();

    let first = first.unwrap();
    assert_eq!(first.state, OperationState::Preparing);
    assert_eq!(first, repeated.unwrap());
    assert_eq!(before_replay, after_replay);
    // Confirmed in memory, written only by the switch-over (D4).
    assert!(first
        .effects
        .iter()
        .all(|effect| effect.provider != provider));
    let phase = provider.strip_prefix("native-replacement-").unwrap();
    let held = store.replacement_setup.held_for_test(phase);
    assert!(held.len() == 1 && held[0].observation.is_some() && !held[0].unknown);
    assert!(
        first_epoch,
        "positive resource capture revoked the original queued old-source epoch"
    );
    assert!(
        replay_epoch,
        "identical capture replay revoked actual old-source IO"
    );
}
