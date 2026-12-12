//! Exact dormant activation ledger keeps original scene revisions and IO.
use super::*;
use std::collections::BTreeMap;
fn observed(
    store: &Store,
    read: &crate::NativeReplacementSceneRead,
    sources: &[Arc<crate::NativeMediaOrigin>],
) -> BTreeMap<String, (u64, u64)> {
    let c = store.connection().unwrap();
    let mut values = BTreeMap::new();
    for source in sources {
        let revision: u64 = c.query_row(
            "SELECT json_extract(readiness_json,'$.stream_revision') FROM connections WHERE id=?1 AND generation=?2",
            params![source.connection_id(),source.generation()], |row| row.get(0),
        ).unwrap();
        values.insert(source.runtime_connection_id().into(), (revision, revision));
    }
    values.insert(read.media().target().runtime_connection_id.clone(), (2, 3));
    values
}
fn key(store: &Store, record: &str) -> Key {
    let mut key = root_key(store, record, "activate", Stage::Begin);
    let mut expected: serde_json::Value = serde_json::from_str(&key.expected).unwrap();
    expected["candidate_only"] = serde_json::json!(true);
    key.expected = crate::provisioning::canonical_json(&expected).unwrap();
    key
}
#[test]
fn candidate_only_activation_preserves_original_io_stamp_and_connection_revisions() {
    let (f, _, command, _, origin, sources) = resource_fixture_scene();
    let store = Arc::new(f.store);
    let id = record_id(&store, &command);
    record(&store, &applied(&store, &origin, &sources, Phase::Attach));
    let before: Vec<_> = sources
        .iter()
        .map(|source| {
            store
                .connection()
                .unwrap()
                .query_row(
                    "SELECT readiness_json FROM connections WHERE id=?1",
                    [source.connection_id()],
                    |row| row.get::<_, String>(0),
                )
                .unwrap()
        })
        .collect();
    let mut watcher = store.start_media_authorization_watcher().unwrap();
    let source = source_snapshot(&store, &sources[0]);
    let io = source_admitted(&source);
    let stamp = io.snapshot_stamp().unwrap();
    let epoch = io.packet_epoch().unwrap();
    let cutoff = io.expires_at();
    let read = complete(&store, &origin, &sources);
    let audience = read
        .capture_candidate_only_activation_revisions(observed(&store, &read, &sources))
        .unwrap();
    assert_eq!(
        store
            .begin_native_replacement_scene_media_phase(origin.clone(), Phase::Activate, &read)
            .unwrap_err()
            .code,
        "forbidden"
    );
    let attempt = store
        .begin_native_replacement_candidate_activation(origin.clone(), &read)
        .unwrap();
    let expected = attempt.expected().unwrap();
    let capture = attempt
        .applied(expected)
        .unwrap()
        .with_audience_revisions(audience)
        .unwrap();
    drop(read);
    assert!(io.current() && epoch.current());
    let result = record(&store, &capture);
    assert_eq!(record(&store, &capture), result);
    assert_eq!(counts(&store, &id), (2, 2));
    assert!(io.current() && epoch.current());
    assert_eq!(io.expires_at(), cutoff);
    assert!(source.admit_original(stamp).unwrap().current());
    for (source, before) in sources.iter().zip(before) {
        let after: String = store
            .connection()
            .unwrap()
            .query_row(
                "SELECT readiness_json FROM connections WHERE id=?1",
                [source.connection_id()],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            after, before,
            "candidate activation rewrote an original Connection"
        );
    }
    let read = complete(&store, &origin, &sources);
    let ready = store
        .begin_native_replacement_scene_media_phase(origin.clone(), Phase::Readiness, &read)
        .unwrap();
    let expected = ready.expected().unwrap();
    drop(read);
    record(&store, &ready.applied(expected).unwrap());
    assert!(io.current() && epoch.current());
    drop(io);
    drop(source);
    watcher.shutdown().unwrap();
}
#[test]
fn candidate_only_revision_capture_rejects_outside_change_missing_extra_and_wrong_before() {
    let (f, _, command, _, origin, sources) = resource_fixture_scene();
    record(
        &f.store,
        &applied(&f.store, &origin, &sources, Phase::Attach),
    );
    let read = complete(&f.store, &origin, &sources);
    let good = observed(&f.store, &read, &sources);
    let outside = sources[0].runtime_connection_id().to_owned();
    let target = read.media().target().runtime_connection_id.clone();
    for mode in 0..6 {
        let mut changed = good.clone();
        match mode {
            0 => {
                changed.get_mut(&outside).unwrap().1 += 1;
            }
            1 => {
                changed.remove(&outside);
            }
            2 => {
                changed.insert("foreign-controller".into(), (1, 1));
            }
            3 => {
                changed.get_mut(&outside).unwrap().0 += 1;
            }
            4 => {
                changed.get_mut(&target).unwrap().1 = 2;
            }
            _ => {
                changed.get_mut(&target).unwrap().1 = 4;
            }
        }
        assert!(read
            .capture_candidate_only_activation_revisions(changed)
            .is_err());
    }
    assert!(read
        .capture_candidate_only_activation_revisions(good)
        .is_ok());
    assert_eq!(counts(&f.store, &record_id(&f.store, &command)), (1, 1));
}
#[test]
fn candidate_activation_requires_confirmed_attach_and_same_complete_current_scene() {
    let (f, _, command, _, origin, sources) = resource_fixture_scene();
    let read = complete(&f.store, &origin, &sources);
    assert_eq!(
        f.store
            .begin_native_replacement_candidate_activation(origin.clone(), &read)
            .unwrap_err()
            .code,
        "not-ready"
    );
    drop(read);
    assert_eq!(counts(&f.store, &record_id(&f.store, &command)), (0, 0));
    record(
        &f.store,
        &applied(&f.store, &origin, &sources, Phase::Attach),
    );
    let read = complete(&f.store, &origin, &sources);
    let (foreign, _, _, _, foreign_origin, _) = resource_fixture_scene();
    assert_eq!(
        f.store
            .begin_native_replacement_candidate_activation(foreign_origin, &read)
            .unwrap_err()
            .code,
        "forbidden"
    );
    drop(foreign);
    let cutoff = read.expires_at();
    let until = Instant::now() + Duration::from_secs(6);
    while crate::now() < cutoff && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(crate::now() >= cutoff);
    assert!(!read.current());
    assert_eq!(
        f.store
            .begin_native_replacement_candidate_activation(origin, &read)
            .unwrap_err()
            .code,
        "forbidden"
    );
}
#[test]
fn uncertain_candidate_activation_retains_writer_and_real_io_drain() {
    let (f, _, command, _, origin, sources) = resource_fixture_scene();
    let store = Arc::new(f.store);
    record(&store, &applied(&store, &origin, &sources, Phase::Attach));
    let read = complete(&store, &origin, &sources);
    let capture = store
        .begin_native_replacement_candidate_activation(origin.clone(), &read)
        .unwrap()
        .uncertain();
    drop(read);
    let mut watcher = store.start_media_authorization_watcher().unwrap();
    let source = source_snapshot(&store, &sources[0]);
    let io = source_admitted(&source);
    let epoch = io.packet_epoch().unwrap();
    blocked_capture(&store, &capture, || !epoch.current());
    assert!(!epoch.current());
    drop(io);
    drop(source);
    assert_eq!(record(&store, &capture).state, OperationState::Unknown);
    assert_eq!(counts(&store, &record_id(&store, &command)), (2, 2));
    watcher.shutdown().unwrap();
}
