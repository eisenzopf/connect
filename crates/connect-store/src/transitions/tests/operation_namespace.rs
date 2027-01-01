//! Both writers share the real Store file. These checks stop at admission.
//! They do not dispatch a physical handoff or complete a Session end.
use super::*;
use connect_durable as d;

fn open(store: &Store) -> Arc<d::Durable> {
    if let Some(writer) = store.test_writer() {
        return writer;
    }
    let writer = Arc::new(
        d::Durable::open(
            store.path(),
            d::Config {
                installation_id: [3; 16],
                id_secret: [5; 32],
                meter: true,
                transition_journal: Some(crate::runtime_transition_journal()),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    store.bind_session_writer(&writer).unwrap();
    writer
}

async fn provision(f: &Fixture, writer: &d::Durable, i: usize) -> d::PrincipalKey {
    let id = f.ids[i].clone();
    let tenant = f.store.identity_durable_keys(&id).unwrap().tenant_id;
    let key = writer
        .write(move |tx| {
            let tenant = match tx.reads().tenant_by_id(&tenant)? {
                Some(key) => key,
                None => tx.provision_tenant(&tenant)?,
            };
            // The Store's own fixture provisions its people when it is opened.
            match tx.reads().principal_by_id(tenant, &id)? {
                Some(key) => Ok(key),
                None => tx.provision_principal(tenant, &id),
            }
        })
        .await
        .unwrap()
        .value;
    f.store
        .record_identity_durable_keys(&f.ids[i], key.tenant().get(), key.get())
        .unwrap();
    key
}

fn handoff(f: &Fixture, id: &str) -> TransitionRequest {
    let mut req = f.request(id);
    req.connection_id = Some("conn-alice".into());
    req.intent = TransitionIntent::Handoff {
        source_participant: f.parts[0].clone(),
        target_participant: f.parts[2].clone(),
        retained_connid: "conn-bob".into(),
        candidate_connid: Some("conn-carol".into()),
        outgoing: OutgoingDisposition::Leave,
        role_scope: RoleScope::Conversation,
        expected_conversation_revision: Some(
            f.store
                .membership_snapshot(&f.keys[0], &f.cid)
                .unwrap()
                .revision,
        ),
    };
    req
}

/// An end is accepted only by the writer that serves the Session's membership
/// journal, because it must keep room for the notices of the end. This writer
/// serves the Store alone. So an end can only show here that a taken name is
/// refused, and the operation that takes the name is an update of a connection.
async fn reserve(
    f: &Fixture,
    writer: &d::Durable,
    owner: d::PrincipalKey,
    i: usize,
    id: &'static str,
    command: d::Command,
) -> d::Result<d::Accept> {
    let issuer = d::OfferAuthority {
        actor_participant_id: f.parts[i].clone(),
        actor_epoch: 1,
        initiator_identity: f.ids[i].clone(),
    };
    let (connection_id, authority) = match command {
        d::Command::SessionEnd => (None, d::OperationAuthority::SessionEnd(issuer)),
        d::Command::ConnectionUpdate => (
            Some("conn-alice".into()),
            d::OperationAuthority::Update(issuer),
        ),
        _ => unreachable!(),
    };
    let source = d::OperationSource {
        conversation_id: f.cid.clone(),
        session_id: f.sid.clone(),
        expected_revision: Some(f.rev),
        connection_id,
        authority: Some(authority),
    };
    let journal = f.store.conversation_key(&f.cid).unwrap();
    let done = writer
        .write(move |tx| {
            tx.accept_with_source(
                d::AcceptIntent {
                    owner,
                    operation_id: id.as_bytes(),
                    command,
                    digest: &[9; 32],
                    journal,
                    session: None,
                    terminal_reserve: None,
                    expires_at: Some(i64::MAX),
                },
                Some(&source),
            )
        })
        .await?;
    let expected = if matches!(done.value, d::Accept::New(_)) {
        1
    } else {
        2
    };
    assert_eq!(done.cost.data_statements(), expected);
    Ok(done.value)
}

#[tokio::test]
async fn stored_transition_blocks_the_same_principals_end_but_allows_another_issuer() {
    let f = Fixture::new();
    let req = handoff(&f, "same-id");
    let original = f.store.admit_transition(&f.keys[0], req.clone()).unwrap();
    let writer = open(&f.store);
    let alice = provision(&f, &writer, 0).await;
    let bob = provision(&f, &writer, 1).await;
    for id in ["same-id", "create"] {
        for command in [d::Command::SessionEnd, d::Command::ConnectionUpdate] {
            let result = reserve(&f, &writer, alice, 0, id, command).await;
            assert!(
                matches!(result, Err(d::Error::Conflict(_))),
                "{id} {command:?}"
            );
        }
    }
    let d::Accept::New(accepted) =
        reserve(&f, &writer, bob, 1, "same-id", d::Command::ConnectionUpdate)
            .await
            .unwrap()
    else {
        panic!("different principal")
    };
    let d::Accept::Replay(replay) =
        reserve(&f, &writer, bob, 1, "same-id", d::Command::ConnectionUpdate)
            .await
            .unwrap()
    else {
        panic!("same principal replay")
    };
    assert_eq!(accepted.op(), replay.op);
    assert_eq!(f.store.admit_transition(&f.keys[0], req).unwrap(), original);
    assert_eq!(counts(&f.store, "same-id").1, 1);
}

fn counts(store: &Store, id: &str) -> (u64, u64) {
    store
        .connection()
        .unwrap()
        .query_row(
            "SELECT (SELECT count(*) FROM operations WHERE operation_id=?1),
                (SELECT count(*) FROM durable_operations WHERE operation_id=CAST(?1 AS BLOB))",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
}

fn activity(store: &Store) -> (u64, u64) {
    store
        .connection()
        .unwrap()
        .query_row(
            "SELECT (SELECT count(*) FROM conversations), (SELECT count(*) FROM journal)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
}

// Trace only this Store connection and never retain SQL arguments.
fn create(store: &Store, key: &str, op: &Operation) -> Result<connect_protocol::Outcome> {
    thread_local! {
        static GUARDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        static READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    fn trace(sql: &str) {
        if sql.contains("durable_operations") {
            if sql.starts_with("INSERT INTO operations(") {
                GUARDS.set(GUARDS.get() + 1);
            } else if sql.trim_start().starts_with("SELECT ") {
                READS.set(READS.get() + 1);
            }
        }
    }
    GUARDS.set(0);
    READS.set(0);
    store.connection().unwrap().trace(Some(trace));
    let result = store.execute(key, op);
    store.connection().unwrap().trace(None);
    // A Conversation is saved without the older operations table now, so its
    // admission needs no statement over the writer's operations either.
    assert_eq!((GUARDS.get(), READS.get()), (0, 0));
    result
}

#[tokio::test]
async fn stored_end_blocks_unswitched_transition_and_control_even_after_restart() {
    let mut f = Fixture::new();
    let writer = open(&f.store);
    let alice = provision(&f, &writer, 0).await;
    let d::Accept::New(handle) = reserve(
        &f,
        &writer,
        alice,
        0,
        "original",
        d::Command::ConnectionUpdate,
    )
    .await
    .unwrap() else {
        panic!("new end")
    };
    let req = handoff(&f, "original");
    let conflict = f.store.admit_transition(&f.keys[0], req).unwrap_err();
    assert_eq!(conflict.code, "conflict");
    assert_eq!(counts(&f.store, "original"), (0, 1));
    let path = f.store.path().to_owned();
    drop(writer);
    let saved = f._session_host.take().unwrap().stop_for_restart();
    drop(f.store);
    f.store = Arc::new(Store::open_owned_for_test(&path, Limits::default()).unwrap());
    f._session_host = Some(f.store.restored_session_host_for_test(saved, &f.keys[0]));
    let control = Operation::Create {
        request_id: "original".into(),
        request: connect_protocol::conversations::CreateRequest::persistent(vec![f.ids[2].clone()]),
    };
    let before = activity(&f.store);
    let err = create(&f.store, &f.keys[0], &control).unwrap_err();
    assert_eq!(err.code, "conflict");
    assert_eq!(activity(&f.store), before);
    assert_eq!(counts(&f.store, "original"), (0, 1));
    let initial = create(&f.store, &f.keys[1], &control).unwrap();
    let replay = f.store.execute(&f.keys[1], &control).unwrap();
    assert_eq!(initial, replay);
    assert_eq!(counts(&f.store, "original").1, 1);
    let writer = open(&f.store);
    let d::Accept::Replay(replay) = reserve(
        &f,
        &writer,
        alice,
        0,
        "original",
        d::Command::ConnectionUpdate,
    )
    .await
    .unwrap() else {
        panic!("restart returned a new operation")
    };
    assert_eq!(handle.op(), replay.op);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_racing_control_and_runtime_admission_have_one_owner() {
    let f = Fixture::new();
    let writer = open(&f.store);
    let alice = provision(&f, &writer, 0).await;
    let control = Operation::Create {
        request_id: "racing".into(),
        request: connect_protocol::conversations::CreateRequest::persistent(vec![f.ids[2].clone()]),
    };
    let store = f.store.clone();
    let key = f.keys[0].clone();
    let again = control.clone();
    let start = Arc::new(std::sync::Barrier::new(2));
    let barrier = start.clone();
    let write = tokio::task::spawn_blocking(move || {
        barrier.wait();
        store.execute(&key, &control)
    });
    start.wait();
    let runtime = reserve(
        &f,
        &writer,
        alice,
        0,
        "racing",
        d::Command::ConnectionUpdate,
    )
    .await;
    let stored = write.await.unwrap();
    match (stored, runtime) {
        (Ok(created), Err(d::Error::Conflict(_))) => {
            assert_eq!(counts(&f.store, "racing").1, 0);
            assert_eq!(f.store.execute(&f.keys[0], &again).unwrap(), created);
        }
        (Err(e), Ok(d::Accept::New(_))) if e.code == "conflict" => {
            assert_eq!(counts(&f.store, "racing"), (0, 1));
        }
        _ => panic!("exactly one original must commit, the other must conflict"),
    }
}
