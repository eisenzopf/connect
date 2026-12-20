//! Actual published native audio custody around an opaque controlled Core capture.
//! Store metadata fixture: no decoded media/Core effect execution is claimed here.
use super::*;
use crate::changed_rows::Changed as _;
use std::collections::BTreeMap;

fn capture(m: &Movement) -> crate::NativeReplacementCommitted {
    let write =
        m.f.store
            .try_native_replacement_scene_write(&m.origin, &m.sources)
            .unwrap();
    let mut observed = BTreeMap::new();
    {
        let c = m.f.store.connection().unwrap();
        for source in &m.sources {
            let before: u64 = c.query_row("SELECT json_extract(readiness_json,'$.stream_revision') FROM connections WHERE id=?1 AND generation=?2",params![source.connection_id(),source.generation()],|r|r.get(0)).unwrap();
            observed.insert(source.runtime_connection_id().to_owned(), before + 1);
        }
    }
    // fixture(true) confirmed private Activate without an audience receipt; its
    // stored private candidate revision is2, as audience::origins derives.
    observed.insert(write.media().target().runtime_connection_id.clone(), 3);
    let audience = write.capture_commit_revisions(observed).unwrap();
    let attempt =
        m.f.store
            .begin_native_replacement_commit(m.origin.clone(), &write)
            .unwrap();
    let expected = attempt.expected().unwrap();
    let captured = attempt
        .committed(expected.clone(), &ready(&write, &expected))
        .unwrap()
        .with_audience_revisions(audience)
        .unwrap();
    drop(write);
    captured
}
pub(super) fn publication(
    store: &Arc<Store>,
    source: &Arc<NativeMediaOrigin>,
) -> (
    crate::NativeMediaSnapshot,
    crate::media_authorization::OwnedWatcher,
) {
    let weak = Arc::downgrade(store);
    let origin = source.clone();
    let snapshot = store
        .register_native_media_snapshot_for(source, None, move || {
            weak.upgrade()
                .ok_or_else(Error::forbidden)?
                .try_native_media_read(&origin, None)
        })
        .unwrap();
    let watcher = store.start_media_authorization_watcher().unwrap();
    (snapshot, watcher)
}
pub(super) fn admit(snapshot: &crate::NativeMediaSnapshot) -> crate::NativeMediaRead {
    let cutoff = std::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        match snapshot.admit() {
            Ok(io) => return io,
            Err(e) if e.code == "authority-busy" && std::time::Instant::now() < cutoff => {
                std::thread::yield_now()
            }
            Err(e) => panic!("original audio snapshot setup refused: {e}"),
        }
    }
}
// Capture admission is deliberately a nonblocking current SQL/file interval.
// A watcher can own primary SQL even while this exact published media epoch is
// healthy. Retry only that same immutable historical observation, never a Core
// effect, new operation ID, different receipt or terminal error.
fn record_same_capture(
    store: &Store,
    captured: &crate::NativeReplacementCommitted,
    original_current: impl Fn() -> bool,
) -> crate::Result<connect_protocol::transitions::OperationRecord> {
    let cutoff = std::time::Instant::now() + std::time::Duration::from_secs(2);
    let mut busy = 0;
    loop {
        match store.record_native_replacement_committed(captured) {
            Err(error)
                if error.code == "authority-busy"
                    && original_current()
                    && std::time::Instant::now() < cutoff =>
            {
                busy += 1;
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            result => {
                if busy != 0 || result.is_err() {
                    eprintln!(
                        "same original capture metadata busy_retries={busy} error={:?} diagnostics={}",
                        result.as_ref().err(), captured.projection_diagnostics()
                    );
                }
                return result;
            }
        }
    }
}
#[test]
fn first_positive_commit_capture_preserves_unaffected_audio_io_and_original_queued_epoch() {
    let m = fixture(true);
    // Ready is a current metadata/read admission, not a fabricated decoder or
    // physical completion. Its untrusted wire observation grants no readiness.
    let mut ready_request = m.target_request.clone();
    let crate::PeerCommand::NativeConnectionOffer(target) = &mut ready_request.command else {
        panic!("actual replacement target offer required")
    };
    target.offer["replacement_preparation"]["profile"] = json!("connect-replacement-ready-v1");
    target.offer["replacement_preparation"]["readiness"] = json!({
        "nonce":"controlled-store-readiness", "source_generation":m.sources[0].generation(),
        "target_generation":m.sources[0].generation()+1, "stream_revision":2,
        "audio":{"stream_id":"audio","decoded_samples":1}
    });
    let candidate = target.connection_id.clone();
    let ready_proof = m.f.admit(&ready_request);
    for connection in [
        m.sources[0].connection_id(),
        m.sources[1].connection_id(),
        candidate.as_str(),
    ] {
        assert!(
            m.f.store.authority_covers(
                Store::peer_scopes(&ready_proof),
                &[
                    crate::AuthorityScope::connection(connection, crate::AuthorityMode::Read)
                        .unwrap()
                ]
            ),
            "Ready peer proof omitted exact original Connection Read"
        );
    }
    let ready_read =
        m.f.store
            .native_replacement_ready_read_with_peer(
                &m.started,
                &ready_request.credentials[0],
                &ready_proof,
            )
            .unwrap();
    assert!(ready_read.source().current());
    drop(ready_read);
    drop(ready_proof);
    // Internal Start continuation uses the mode-aware admission entrypoint.
    // It needs the same exact connection Readers as the original peer path.
    let start_origin = &m.start_origin;
    let resumed =
        m.f.store
            .resume_native_replacement_start_authority(
                start_origin,
                &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
            )
            .unwrap();
    let resumed_read =
        m.f.store
            .native_replacement_start_read_under(start_origin, &resumed)
            .unwrap();
    assert!(resumed_read.current());
    drop(resumed_read);
    drop(resumed);
    // Explicit mutation mode must NOT be downgraded by resource classification.
    let writer =
        m.f.store
            .admit_peer_authority_mode(
                &m.target_request,
                &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
                true,
            )
            .unwrap();
    for connection in [
        m.sources[0].connection_id(),
        m.sources[1].connection_id(),
        candidate.as_str(),
    ] {
        assert!(
            m.f.store.authority_covers(
                Store::peer_scopes(&writer),
                &[
                    crate::AuthorityScope::connection(connection, crate::AuthorityMode::Write)
                        .unwrap()
                ]
            ),
            "explicit mutation lost a required Connection Writer"
        );
    }
    assert!(m.f.store.authority_covers(
        Store::peer_scopes(&writer),
        &[crate::AuthorityScope::conversation(&m.f.cid, crate::AuthorityMode::Write).unwrap()]
    ));
    drop(writer);
    let captured = capture(&m);
    let source = m.sources[1].clone();
    let store = Arc::new(m.f.store);
    let (snapshot, mut watcher) = publication(&store, &source);
    let io = admit(&snapshot);
    let has_audio = io.target().offer["streams_offered"]
        .as_array()
        .unwrap()
        .iter()
        .any(|s| {
            s["kind"] == "audio"
                && s["codec_preferences"]
                    .as_array()
                    .is_some_and(|values| values.iter().any(|v| v == "opus"))
        });
    let stamp = io.snapshot_stamp().unwrap();
    let epoch = io.packet_epoch().unwrap();
    let result = record_same_capture(&store, &captured, || io.current() && epoch.current());
    let survived = io.current() && epoch.current();
    let original = snapshot.admit_original(stamp);
    let original_survived = original.as_ref().is_ok_and(|v| v.current());
    drop(original);
    drop(io);
    let queued_survived = epoch.current();
    watcher.shutdown().unwrap();
    assert!(
        has_audio,
        "retained source fixture must grant actual audio media"
    );
    assert!(
        survived && original_survived && queued_survived,
        "first positive historical Commit capture revoked the original queued unaffected audio epoch despite changing no current packet permission"
    );
    let first = result.unwrap();
    let before = Store::inspect_snapshot(store.path()).unwrap();
    let external = rusqlite::Connection::open(store.path()).unwrap();
    external.execute_batch("BEGIN IMMEDIATE").unwrap();
    let replay = store.record_native_replacement_committed(&captured);
    external.execute_batch("ROLLBACK").unwrap();
    assert_eq!(replay.unwrap(), first);
    assert_eq!(Store::inspect_snapshot(store.path()).unwrap(), before);
}

#[test]
fn positive_commit_capture_does_not_preserve_epoch_across_real_credential_revocation() {
    let m = fixture(true);
    let captured = capture(&m);
    let source = m.sources[1].clone();
    let credential = m.f.keys[1].clone();
    let store = Arc::new(m.f.store);
    let (snapshot, mut watcher) = publication(&store, &source);
    let io = admit(&snapshot);
    let stamp = io.snapshot_stamp().unwrap();
    let epoch = io.packet_epoch().unwrap();
    let captured_result =
        record_same_capture(&store, &captured, || io.current() && epoch.current());
    let before_revoke = io.current() && epoch.current();
    let identity = store.revalidate(&credential).unwrap().identity_id;
    let scope = crate::AuthorityScope::identity(&identity, crate::AuthorityMode::Write).unwrap();
    let refused = store.try_acquire_authority(std::slice::from_ref(&scope));
    let code = refused.err().map(|e| e.code);
    let invalidated = !epoch.current();
    watcher.shutdown().unwrap();
    drop(io);
    let writer = store
        .acquire_authority(
            &[scope],
            &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
        )
        .unwrap();
    store
        .connection_with_authority(&writer)
        .unwrap()
        .execute("UPDATE credentials SET revoked=1 WHERE id=?1", [credential])
        .changed();
    drop(writer);
    assert!(
        captured_result.is_ok() && before_revoke,
        "original positive capture refused before actual revoke: {captured_result:?}"
    );
    assert_eq!(code.as_deref(), Some("authority-busy"));
    assert!(invalidated && !epoch.current() && snapshot.admit_original(stamp).is_err());
}

mod source_retirement;

mod commit_sql;

#[test]
fn committed_successor_projection_requires_exact_durable_capture_and_current_publication() {
    let m = fixture_scoped(true, &["stream.subscribe"]);
    let capture = Arc::new(capture(&m));
    let activation = capture.activation().clone();
    assert_eq!(
        m.f.store
            .try_native_committed_successor_projection(capture.clone())
            .unwrap_err()
            .code,
        "forbidden",
        "an unrecorded physical receipt cannot select the committed purpose"
    );
    record_same_capture(&m.f.store, &capture, || true).unwrap();
    let projection =
        m.f.store
            .try_native_committed_successor_projection(capture.clone())
            .unwrap();
    assert!(Arc::ptr_eq(projection.activation(), &activation));
    let read = || {
        m.f.store.try_native_replacement_projection_media_read(
            &m.sources[1],
            None,
            Some((
                activation.origin(),
                Some(crate::NativeReplacementPacketProjection::Committed(
                    &projection,
                )),
            )),
            None,
        )
    };
    let pending = read().unwrap();
    assert!(pending.current());
    let original_cutoff = pending.expires_at();
    assert_eq!(
        pending.source().unwrap().runtime_connection_id,
        activation.origin().runtime_connection_id()
    );
    drop(pending);
    let foreign = Fixture::new();
    assert!(
        foreign
            .store
            .try_native_replacement_projection_media_read(
                &m.sources[1],
                None,
                Some((
                    activation.origin(),
                    Some(crate::NativeReplacementPacketProjection::Committed(
                        &projection
                    ))
                )),
                None,
            )
            .is_err(),
        "a receipt is never authority in another installation"
    );
    assert!(
        m.f.store
            .try_native_replacement_projection_media_read(
                &m.sources[1],
                Some(crate::NativeReplacementPacketProjection::Committed(
                    &projection
                )),
                None,
                None,
            )
            .is_err(),
        "equal purpose cannot replace exact activation-origin identity"
    );
    m.f.store
        .project_native_replacement_committed(&capture, &MetadataOnlyInstalled)
        .unwrap();
    let ordinary = read().unwrap();
    assert!(ordinary.current());
    assert!(
        ordinary.expires_at() > original_cutoff,
        "fresh established facts must not inherit the old provisional deadline"
    );
    assert_eq!(
        ordinary.source().unwrap().runtime_connection_id,
        activation.origin().runtime_connection_id()
    );
    drop(ordinary);
    let m = fixture_scoped(true, &["stream.subscribe"]);
    let cancelled = Arc::new(self::capture(&m));
    record_same_capture(&m.f.store, &cancelled, || true).unwrap();
    let projection =
        m.f.store
            .try_native_committed_successor_projection(cancelled.clone())
            .unwrap();
    cancel(&m.f, &m.key, &m.command);
    assert!(
        m.f.store
            .try_native_replacement_projection_media_read(
                &m.sources[1],
                None,
                Some((
                    cancelled.activation().origin(),
                    Some(crate::NativeReplacementPacketProjection::Committed(
                        &projection
                    ))
                )),
                None,
            )
            .is_err(),
        "a committed receipt cannot conceal current root cancellation"
    );
}

#[test]
fn committed_receive_publication_keeps_the_original_proof_until_fresh_ordinary_facts() {
    let m = fixture_scoped(true, &["stream.subscribe"]);
    let capture = Arc::new(capture(&m));
    record_same_capture(&m.f.store, &capture, || true).unwrap();
    let projection =
        m.f.store
            .try_native_committed_successor_projection(capture.clone())
            .unwrap();
    let store = Arc::new(m.f.store);
    let retained = m.sources[1].clone();
    let successor = capture.activation().origin().clone();
    let weak = Arc::downgrade(&store);
    let target = retained.clone();
    let packet_source = successor.clone();
    let pair_projection = projection.clone();
    let pending = store
        .register_native_media_snapshot_for(&retained, Some(&successor), move || {
            weak.upgrade()
                .ok_or_else(Error::forbidden)?
                .try_native_replacement_projection_media_read(
                    &target,
                    None,
                    Some((
                        &packet_source,
                        Some(crate::NativeReplacementPacketProjection::Committed(
                            &pair_projection,
                        )),
                    )),
                    None,
                )
        })
        .unwrap();
    let weak = Arc::downgrade(&store);
    let packet_source = successor.clone();
    let pending_source = store
        .register_native_media_snapshot_for(&successor, None, move || {
            weak.upgrade()
                .ok_or_else(Error::forbidden)?
                .try_native_replacement_projection_media_read(
                    &packet_source,
                    Some(crate::NativeReplacementPacketProjection::Committed(
                        &projection,
                    )),
                    None,
                    None,
                )
        })
        .unwrap();
    let _watcher = store.start_media_authorization_watcher().unwrap();
    let original = admit(&pending);
    let original_source = admit(&pending_source);
    let original_stamp = original.snapshot_stamp().unwrap();
    let original_cutoff = original.expires_at();
    assert!(
        store
            .try_native_media_read(&retained, Some(&successor))
            .is_err(),
        "a preparing replacement must not authorize the same pair through ordinary facts"
    );
    store
        .project_native_replacement_committed(&capture, &MetadataOnlyInstalled)
        .unwrap();
    // The former route handoff reused this same healthy publication and its
    // original cutoff, even after durable ordinary authority was available.
    store.try_prepare_native_media_snapshot(&pending).unwrap();
    let reused = pending.admit().unwrap();
    assert_eq!(reused.expires_at(), original_cutoff);
    assert!(reused.snapshot_stamp() == Some(original_stamp));
    let until = std::time::Instant::now() + std::time::Duration::from_secs(1);
    loop {
        match store.try_stop_native_media_snapshot_refresh(&pending) {
            Ok(()) => break,
            Err(error) if error.code == "authority-busy" && std::time::Instant::now() < until => {
                std::thread::yield_now();
            }
            Err(error) => panic!("original receive retirement refused: {error:?}"),
        }
    }
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let gate = ready.clone();
    let weak = Arc::downgrade(&store);
    let target = retained.clone();
    let packet_source = successor.clone();
    let established = store
        .register_native_media_snapshot_for(&retained, Some(&successor), move || {
            if !gate.load(std::sync::atomic::Ordering::Acquire) {
                return Err(Error::new(
                    "authority-busy",
                    "controlled ordinary factory hold",
                ));
            }
            weak.upgrade()
                .ok_or_else(Error::forbidden)?
                .try_native_media_read(&target, Some(&packet_source))
        })
        .unwrap();
    let before = established
        .admit_after_replacement(&pending, Some((&original_source, &successor)))
        .unwrap();
    assert!(before.current() && original.current());
    assert!(before.snapshot_stamp() == Some(original_stamp));
    ready.store(true, std::sync::atomic::Ordering::Release);
    drop(admit(&established));
    let after = established.admit_after_replacement(&pending, None).unwrap();
    assert!(after.current() && original.current());
    assert!(after.snapshot_stamp() != Some(original_stamp));
    assert!(after.expires_at() > original_cutoff);
    assert!(established
        .admit_after_replacement(&pending, Some((&original_source, &successor)))
        .unwrap()
        .current());
    assert!(established.admit_original(original_stamp).is_err());
    {
        let _clock = crate::test_clock::Clock::at(original_cutoff);
        assert!(!original.current());
        assert!(pending.admit_original(original_stamp).is_err());
        assert!(established
            .admit_after_replacement(&pending, Some((&original_source, &successor)))
            .is_err());
        assert!(established
            .admit_after_replacement(&pending, None)
            .unwrap()
            .current());
    }
}

#[test]
fn committed_successor_projection_excludes_only_old_connection_and_keeps_current_identity_fences() {
    for ordinary in [false, true] {
        let m = fixture_scoped(true, &["stream.subscribe"]);
        let capture = Arc::new(capture(&m));
        record_same_capture(&m.f.store, &capture, || true).unwrap();
        let projection =
            m.f.store
                .try_native_committed_successor_projection(capture.clone())
                .unwrap();
        let activation = capture.activation().clone();
        if ordinary {
            m.f.store
                .project_native_replacement_committed(&capture, &MetadataOnlyInstalled)
                .unwrap();
        }
        let read = || {
            m.f.store.try_native_replacement_projection_media_read(
                &m.sources[1],
                None,
                Some((
                    activation.origin(),
                    Some(crate::NativeReplacementPacketProjection::Committed(
                        &projection,
                    )),
                )),
                None,
            )
        };
        let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(1));
        let old =
            m.f.store
                .acquire_authority(
                    &[crate::AuthorityScope::connection(
                        m.sources[0].connection_id(),
                        crate::AuthorityMode::Write,
                    )
                    .unwrap()],
                    &wait,
                )
                .unwrap();
        assert!(
            read().unwrap().current(),
            "OLD's historical retirement must not fence the new physical source"
        );
        drop(old);
        let selected_identity = &m.f.keys[1];
        let identity = m.f.store.revalidate(selected_identity).unwrap().identity_id;
        let current =
            m.f.store
                .acquire_authority(
                    &[
                        crate::AuthorityScope::identity(&identity, crate::AuthorityMode::Write)
                            .unwrap(),
                    ],
                    &wait,
                )
                .unwrap();
        assert_eq!(
            read()
                .err()
                .expect("unpublished packet read must be refused")
                .code,
            "authority-busy",
            "current selected identity must still fence media"
        );
        drop(current);
        assert!(read().unwrap().current());
        let actor = m.f.store.revalidate(&m.f.admin).unwrap();
        m.f.store.revoke(&actor, selected_identity).unwrap();
        assert!(
            read().is_err(),
            "fresh authorization must reject selected credential revocation"
        );
    }
}

#[test]
fn committed_successor_same_handle_alias_keeps_epoch_through_ordinary_then_revokes_on_cleanup() {
    let m = fixture_scoped(true, &["stream.subscribe"]);
    use connect_protocol::replacement_activation::{NativeActivationAudience, NativeSequenceCut};

    let mut capture = capture(&m);
    let crate::PeerCommand::NativeConnectionOffer(offer) = &m.target_request.command else {
        panic!("exact signed native replacement target offer required");
    };
    let streams = offer.offer["streams_offered"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|stream| stream["kind"] == "audio" && stream["direction"] != "sendonly")
        .enumerate()
        .map(|(index, stream)| NativeSequenceCut {
            stream_id: stream["id"].as_str().unwrap().into(),
            stream_local_id: (index + 1).try_into().unwrap(),
            stream_generation: 1,
            physical_incarnation: "1234567890abcdef1234567890abcdef".into(),
            sequence_space: "native-outer-u32".into(),
            public_sequence_floor: 0,
            cursor_ordinal: 0,
            submission_observed: false,
        })
        .collect::<Vec<_>>();
    assert!(!streams.is_empty());
    capture
        .capture_native_activation(NativeActivationAudience::Public { streams })
        .unwrap();
    assert!(capture.supports_native_quic_successor_projection());
    let capture = Arc::new(capture);
    record_same_capture(&m.f.store, &capture, || true).unwrap();
    let projection =
        m.f.store
            .try_native_committed_successor_projection(capture.clone())
            .unwrap();
    let target = m.sources[1].clone();
    let source = capture.activation().origin().clone();
    let store = Arc::new(m.f.store);
    let weak = Arc::downgrade(&store);
    let captured_target = target.clone();
    let captured_source = source.clone();
    let snapshot = store
        .register_native_media_snapshot_for(&target, Some(&source), move || {
            weak.upgrade()
                .ok_or_else(Error::forbidden)?
                .try_native_replacement_projection_media_read(
                    &captured_target,
                    None,
                    Some((
                        &captured_source,
                        Some(crate::NativeReplacementPacketProjection::Committed(
                            &projection,
                        )),
                    )),
                    None,
                )
        })
        .unwrap();
    let mut watcher = store.start_media_authorization_watcher().unwrap();
    let io = admit(&snapshot);
    let stamp = io.snapshot_stamp().unwrap();
    let epoch = io.packet_epoch().unwrap();
    drop(io);
    // This is exactly the application Handle clone used for the ordinary
    // key. No newer read repairs the original packet's epoch or stamp.
    let alias = snapshot.clone();
    drop(snapshot);
    assert!(
        epoch.current(),
        "removing the old phase key must not revoke the same alias"
    );
    store
        .project_native_replacement_committed(&capture, &MetadataOnlyInstalled)
        .unwrap();
    assert!(
        epoch.current(),
        "OLD retirement/publication must not revoke selected successor media"
    );
    let after = alias.admit_original(stamp).unwrap();
    assert!(after.current());
    assert_eq!(
        after.source().unwrap().runtime_connection_id,
        source.runtime_connection_id()
    );
    drop(after);
    drop(alias);
    assert!(
        !epoch.current(),
        "last actual application owner still revokes queued metadata"
    );
    watcher.shutdown().unwrap();
}
