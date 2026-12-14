use super::*;
use connect_store::StoreChange;
use tokio::time::timeout;

#[tokio::test]
async fn actual_worker_recovers_once_and_never_scans_for_an_unrelated_commit() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../.local/gate-6/reconnect-service");
    std::fs::create_dir_all(&root).unwrap();
    let directory = tempfile::tempdir_in(root).unwrap();
    let store = Arc::new(
        Store::initialize(
            &directory.path().join("state.sqlite3"),
            connect_protocol::Limits::default(),
        )
        .unwrap(),
    );
    let (inputs, rx) = Inputs::new(4);
    let signal: Arc<dyn StoreChangeSignal> = inputs.clone();
    store.register_store_changes(&signal).unwrap();
    let stop = CancellationToken::new();
    let (tx, mut trace) = tokio::sync::mpsc::unbounded_channel();
    let mut worker = Worker {
        store,
        inputs: inputs.clone(),
        rx,
        stop: stop.clone(),
        runtime: Weak::new(),
        agenda: Agenda::default(),
        claims: HashSet::new(),
        cursor: String::new(),
        recover_again: false,
        trace: Some(tx),
    };
    let task = tokio::spawn(async move {
        worker.run().await;
    });
    let limit = Duration::from_secs(5);
    assert_eq!(timeout(limit, trace.recv()).await.unwrap(), Some(Job::Seed));
    signal.committed();
    signal.changed(&StoreChange::PeerAuthority);
    assert!(timeout(Duration::from_millis(1200), trace.recv())
        .await
        .is_err());
    for _ in 0..2 {
        signal.changed(&StoreChange::SessionInput("s".into()));
    }
    assert_eq!(
        timeout(limit, trace.recv()).await.unwrap(),
        Some(Job::Recheck("s".into()))
    );
    assert!(timeout(Duration::from_millis(300), trace.recv())
        .await
        .is_err());
    signal.changed(&StoreChange::RecoverSessions);
    assert_eq!(timeout(limit, trace.recv()).await.unwrap(), Some(Job::Seed));
    stop.cancel();
    timeout(limit, task).await.unwrap().unwrap();
}
