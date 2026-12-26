//! Actual published native audio custody around an opaque controlled Core capture.
//! Store metadata fixture: no decoded media/Core effect execution is claimed here.
use super::*;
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

mod source_retirement;

mod commit_sql;
