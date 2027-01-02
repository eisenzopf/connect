use super::*;
use rvoip_uctp::v2::reachability::PeerTransport;
use tokio_util::sync::CancellationToken;

#[tokio::test(flavor = "current_thread")]
async fn physical_cold_reopen_closes_its_pending_batch_without_async_custodian_progress() {
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(
        connect_store::Store::initialize(
            &directory.path().join("state.sqlite3"),
            Default::default(),
        )
        .unwrap(),
    );
    let runtime = Runtime::new(store.clone()).unwrap();
    assert!(runtime.native_recovery_worker.lock().unwrap().is_none());
    let cutoff = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    let context =
        || NativeTransportContext::new(PeerTransport::Quic, CancellationToken::new(), cutoff, ());
    let started = tokio::time::Instant::now();
    let first = runtime.physical(context()).unwrap();
    let first_took = started.elapsed();
    let original = Arc::downgrade(&first);
    drop(first);
    assert!(original.upgrade().is_none());
    // No yield and no async custodian exists. A synchronous admission that waits
    // for such a task would consume its original cutoff and fail here.
    // The limit is far above what a slow disk needs for two openings.
    let started = tokio::time::Instant::now();
    let second = runtime.physical(context());
    let second_took = started.elapsed();
    let elapsed_ok = tokio::time::Instant::now() < cutoff;
    let refused = second.as_ref().err().map(|error| error.code.clone());
    drop(second);
    let reaped = store.reap_idle_packet_observers().unwrap();
    runtime.stop.cancel();
    runtime
        .core
        .drain_connection_lifecycle_tasks()
        .await
        .unwrap();
    assert!(
        refused.is_none() && elapsed_ok,
        "cold physical reopen waited for an unavailable executor custodian: \
         first {first_took:?}, second {second_took:?}, refused {refused:?}"
    );
    assert!(reaped);
}
