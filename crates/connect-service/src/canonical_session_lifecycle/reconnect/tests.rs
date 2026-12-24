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
        runtime: Weak::new().into(),
        agenda: Agenda::default(),
        claims: HashSet::new(),
        cursor: String::new(),
        resident: Default::default(),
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_terminal_notification_releases_only_a_confirmed_closed_owner() {
    use connect_protocol::{
        session_control::{Action, Request},
        Operation, Outcome,
    };
    use connect_session_runtime::{ConnectionId, ParticipantId};
    let directory = tempfile::tempdir().unwrap();
    let store = Arc::new(
        Store::initialize(&directory.path().join("state.sqlite3"), Default::default()).unwrap(),
    );
    let actor = store.create_identity("actor").unwrap().id;
    let other = store.create_identity("other").unwrap().id;
    let key = store
        .issue(
            &actor,
            connect_store::Scope::operator(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let service = crate::session_runtime::durable_open::test_session_host(store.clone()).await;
    let Outcome::Conversation(room) = store
        .execute(
            &key.id,
            &Operation::Create {
                request_id: "room".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![
                    other.clone()
                ]),
            },
        )
        .unwrap()
    else {
        panic!("room")
    };
    let member = |identity: &str| {
        room.participants
            .iter()
            .find(|p| p.identity_id == identity)
            .unwrap()
            .participant_id
            .clone()
    };
    let runtime = service.canonical_runtime.get().unwrap().clone();
    let request = Request {
        operation_id: "scope-invite".into(),
        conversation_id: room.id.clone(),
        session_id: "invited".into(),
        by_participant: None,
        expected_revision: None,
        action: Action::Invite {
            participants: vec![member(&other)],
            medium: "voice".into(),
            intent: "phone-callback".into(),
            capabilities: serde_json::json!({"audio":["g.711-mu"]}),
        },
    };
    store
        .execute_session_control_record(&key.id, request.clone())
        .unwrap();
    let owner = runtime.session_owner.get().unwrap();
    let project = |id: &str| {
        let session =
            crate::session_runtime::session_key(Some(runtime.session_namespace.as_str()), id)
                .unwrap();
        owner
            .project_attach(
                session.clone(),
                ConnectionId::new(id).unwrap(),
                ParticipantId::new(member(&actor)).unwrap(),
                1,
                &room.id,
                0,
            )
            .unwrap();
        session
    };
    let absent = project("never-created");
    // A Store-side command commits without the normal service callback.
    let result = store
        .execute_session_control_record(
            &key.id,
            Request {
                operation_id: "scope-cancel".into(),
                action: Action::Cancel {
                    reason_code: 487,
                    reason: "request-cancelled".into(),
                },
                expected_revision: Some(0),
                ..request
            },
        )
        .unwrap();
    assert_eq!(
        result.state,
        connect_protocol::transitions::OperationState::Completed
    );
    // The runtime that ran the cancellation retires its own slot. A late
    // attachment can still open one that no terminal notification will reach.
    let ended =
        crate::session_runtime::session_key(Some(runtime.session_namespace.as_str()), "invited")
            .unwrap();
    timeout(Duration::from_secs(5), async {
        while owner.resolve(&ended).is_ok() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the cancelled Session kept its slot");
    let real = project("invited");
    assert!(owner.resolve(&real).is_ok());
    let (inputs, rx) = Inputs::new(1);
    let stop = CancellationToken::new();
    let mut worker = Worker {
        store,
        inputs: inputs.clone(),
        rx,
        stop: stop.clone(),
        runtime: Arc::downgrade(&runtime).into(),
        agenda: Agenda::default(),
        claims: HashSet::new(),
        cursor: String::new(),
        resident: Default::default(),
        recover_again: false,
        trace: None,
    };
    inputs.changed(&StoreChange::SessionInput("unrelated".into()));
    inputs.changed(&StoreChange::SessionInput("invited".into()));
    let task = tokio::spawn(async move {
        worker.run().await;
    });
    timeout(Duration::from_secs(5), async {
        while owner.resolve(&real).is_ok() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("missed terminal owner retained");
    assert!(
        owner.resolve(&absent).is_ok(),
        "absence is not terminal evidence"
    );
    stop.cancel();
    task.await.unwrap();
    service.drain_canonical_runtime().await.unwrap();
}
