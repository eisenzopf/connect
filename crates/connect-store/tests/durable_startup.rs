//! The durable writer must bootstrap without a Session owner on its SQL
//! connection. Only a reader bound to the live roster may disclose the event.
use connect_durable::{Config, Durable};
use connect_protocol::{
    conversations::CreateRequest,
    events::{EventQuery, SnapshotQuery},
    Limits, Operation, Outcome,
};
use connect_store::{runtime_transition_journal, RuntimeJournalEntry, Scope, Store};
use serde_json::json;

fn writer(store: &Store) -> Durable {
    try_writer(store).unwrap()
}

fn try_writer(store: &Store) -> connect_durable::Result<Durable> {
    Durable::open(
        store.path(),
        Config {
            installation_id: [1; 16],
            id_secret: [2; 32],
            transition_journal: Some(
                store
                    .session_capacity(runtime_transition_journal())
                    .unwrap(),
            ),
            ..Config::default()
        },
    )
}

/// A Session host that holds no facts of its own. The transition journal's
/// rows are the Store's to project; the host only has to be there.
struct Host;
impl connect_store::RuntimeSessionMedia for Host {
    fn snapshot_ready(&self, _: &str) -> bool {
        true
    }
    fn journal(
        &self,
        _: i64,
        _: i64,
        _: &[u8],
        _: &connect_store::Actor,
        _: &str,
        _: u64,
    ) -> connect_protocol::Result<
        Option<(
            String,
            connect_protocol::events::JournalData,
            Option<String>,
        )>,
    > {
        Ok(None)
    }
    fn event(
        &self,
        _: &str,
        _: &str,
    ) -> Option<(
        connect_protocol::events::JournalData,
        Vec<connect_protocol::membership::MemberView>,
    )> {
        None
    }
    fn status(&self, _: &str) -> Option<connect_store::RuntimeSessionStatus> {
        None
    }
    fn subjects(&self, _: &str, _: usize) -> Vec<String> {
        Vec::new()
    }
    fn wake(&self, _: &str) {}
    fn connected(
        &self,
        _: &str,
        _: connect_store::RuntimeTelephoneFlow,
    ) -> connect_protocol::Result<()> {
        Err(connect_protocol::Error::forbidden())
    }
    fn retired(&self, _: &str, _: &str, _: u64) {}
    fn joined(&self, _: &str, _: &str, _: u64) -> bool {
        false
    }
}

#[path = "common/roster.rs"]
mod roster;
use roster::roster;

#[tokio::test]
async fn fresh_store_and_restart_preserve_session_audience_checks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let store = Store::initialize(&path, Limits::default()).unwrap();
    let owner = store.create_identity("owner").unwrap().id;
    let peer = store.create_identity("peer").unwrap().id;
    // The installation's own Session writer must be bound before a live room
    // can be created. Activation assigns the durable keys of both identities.
    let host: std::sync::Arc<dyn connect_store::RuntimeSessionMedia> = std::sync::Arc::new(Host);
    let mount = |installation: &Store| {
        let db = std::sync::Arc::new(writer(installation));
        installation.bind_session_writer(&db).unwrap();
        installation.load_runtime_memberships().unwrap();
        installation
            .install_runtime_media(std::sync::Arc::downgrade(&host))
            .unwrap();
        db
    };
    let db = mount(&store);
    let key = store
        .issue(
            &owner,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap()
        .id;
    let Outcome::Conversation(room) = store
        .execute(
            &key,
            &Operation::Create {
                request_id: "create".into(),
                request: CreateRequest::persistent(vec![peer]),
            },
        )
        .unwrap()
    else {
        panic!("expected conversation")
    };
    let cid = room.id;
    let before = store
        .conversation_snapshot(
            &key,
            &cid,
            SnapshotQuery {
                page: None,
                limit: None,
            },
        )
        .unwrap()
        .cursor;
    let current = roster(&store, &key, &cid, &owner);
    let event = RuntimeJournalEntry::operation(
        "rt-authorized".into(),
        owner.clone(),
        cid.clone(),
        "operation_updated".into(),
        json!({
            "operation_id":"replace-1",
            "command_type":"connection.replace",
            "record_id":"7",
            "state":"completed",
            "source_kind":"session",
            "source_id":current.session.id,
            "replacement_subjects":[owner,current.counterpart_identity]
        })
        .to_string(),
        1,
        None,
    );
    store.publish_runtime_roster(current).unwrap();
    let unit = store.runtime_journal_unit().unwrap();
    db.write(move |tx| {
        tx.append_transition_journal(&[event])?;
        Ok(unit)
    })
    .await
    .unwrap();
    let read = |store: &Store, cursor: &str| {
        store
            .conversation_events(
                &key,
                &cid,
                EventQuery {
                    after: Some(cursor.to_owned()),
                    ..Default::default()
                },
            )
            .map(|page| page.events)
    };
    let delivered = read(&store, &before).unwrap();
    assert_eq!(delivered.len(), 1);
    assert_eq!(delivered[0].event_id, "rt-authorized");
    drop(store);
    drop(db);
    let store = Store::open(&path, Limits::default()).unwrap();
    let db = mount(&store);
    store.verify_durable_bindings().unwrap();
    assert!(read(&store, &before).unwrap().is_empty());
    store
        .publish_runtime_roster(roster(&store, &key, &cid, &owner))
        .unwrap();
    let mut replay = read(&store, &before).unwrap();
    assert_eq!(replay.len(), 1);
    // Cursor sealing uses a fresh nonce. Both must resume after the same fact.
    for cursor in [&delivered[0].cursor, &replay[0].cursor] {
        assert!(read(&store, cursor).unwrap().is_empty());
    }
    replay[0].cursor.clone_from(&delivered[0].cursor);
    assert_eq!(replay, delivered);
    // An administrative handle has no runtime owner, even in the same process.
    let admin = Store::open_administration(&path, Limits::default()).unwrap();
    // It does not know the running installation's key, and a key that it
    // issues itself reads nothing either.
    assert_eq!(read(&admin, &before).unwrap_err().code, "unauthorized");
    let own = admin
        .issue(
            &owner,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap()
        .id;
    let query = EventQuery {
        after: Some(before.clone()),
        ..Default::default()
    };
    assert_eq!(
        admin
            .conversation_events(&own, &cid, query)
            .unwrap_err()
            .code,
        "forbidden"
    );
    let mut next = roster(&store, &key, &cid, &owner);
    next.members
        .iter_mut()
        .find(|m| m.member.identity_id == owner)
        .unwrap()
        .member
        .membership_epoch += 1;
    store.publish_runtime_roster(next).unwrap();
    assert!(
        read(&store, &before).unwrap().is_empty(),
        "stale recipient epoch"
    );
    drop(db);
}

#[tokio::test]
async fn store_and_session_reject_colliding_ids_in_both_directions_across_restart() {
    use connect_durable::session_journal::{Fact, Phase};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("namespace.sqlite3");
    let store = Store::initialize(&path, Limits::default()).unwrap();
    let owner = store.create_identity("owner").unwrap().id;
    let peer = store.create_identity("peer").unwrap().id;
    // Bind the real installation before creating a live room. Activation
    // assigns keys to both principals, including imported bootstrap users.
    let mount = |installation: &Store| {
        let db = std::sync::Arc::new(writer(installation));
        installation.bind_session_writer(&db).unwrap();
        installation.load_runtime_memberships().unwrap();
        db
    };
    let mut db = mount(&store);
    let (tenant_k, actor_k) = store.identity_durable_keys(&owner).unwrap().keys.unwrap();
    let key = store
        .issue(
            &owner,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap()
        .id;
    let create = |store: &Store, id: &str| {
        store.execute(
            &key,
            &Operation::Create {
                request_id: id.into(),
                request: CreateRequest::persistent(vec![peer.clone()]),
            },
        )
    };
    let private = move |id: &str| Fact {
        tenant_k,
        actor_k,
        subject_kind: 7,
        subject_k: 91,
        conversation_k: Some(3),
        session_k: Some(91),
        revision: Some(1),
        occurred_ms: 1_800_000_000_000,
        phase: Phase::Immediate {
            mutation_id: id.into(),
            digest: [1; 32],
        },
        body: vec![1],
        deliveries: vec![],
    };
    let Outcome::Conversation(first) = create(&store, "first").unwrap() else {
        panic!("expected room")
    };
    db.write(move |tx| tx.append_session_facts(&[private("second")]))
        .await
        .unwrap();
    let mut store = store;
    for restart in [false, true] {
        if restart {
            drop(store);
            drop(db);
            store = Store::open(&path, Limits::default()).unwrap();
            db = mount(&store);
        }
        assert!(matches!(
            db.write(move |tx| tx.append_session_facts(&[private("third"), private("first")]))
                .await,
            Err(connect_durable::Error::Conflict(_))
        ));
        assert_eq!(create(&store, "second").unwrap_err().code, "conflict");
        for (tenant, actor) in [(tenant_k + 100, actor_k), (tenant_k, actor_k + 100)] {
            let mut forged = private("orphan");
            forged.tenant_k = tenant;
            forged.actor_k = actor;
            assert!(matches!(
                db.write(move |tx| tx.append_session_facts(&[forged])).await,
                Err(connect_durable::Error::Conflict(_))
            ));
        }
        let Outcome::Conversation(replayed) = create(&store, "first").unwrap() else {
            panic!("expected original room")
        };
        assert_eq!(replayed.id, first.id);
        assert!(db
            .read(move |r| r.session_original(tenant_k, actor_k, "third"))
            .await
            .unwrap()
            .value
            .is_none());
    }
    create(&store, "third").unwrap();
    let successor = store
        .issue(
            &owner,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap()
        .id;
    let other = |store: &Store| {
        store.execute(
            &successor,
            &Operation::Create {
                request_id: "simultaneous".into(),
                request: CreateRequest::persistent(vec![peer.clone()]),
            },
        )
    };
    // The Session writer holds the transaction while a second credential
    // for the same principal presents the same ID through the Store path.
    let (started, waiting) = std::sync::mpsc::sync_channel(0);
    let pending = db
        .try_write(move |tx| {
            let rows = tx.append_session_facts(&[private("simultaneous")])?;
            started.send(()).unwrap();
            Ok(rows)
        })
        .unwrap();
    waiting
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    assert!(matches!(
        other(&store).unwrap_err().code.as_str(),
        "conflict" | "busy" | "authority-busy"
    ));
    pending.wait().await.unwrap();
    assert_eq!(other(&store).unwrap_err().code, "conflict");
    assert_eq!(create(&store, "simultaneous").unwrap_err().code, "conflict");
    drop(store);
    drop(db);
    let store = Store::open(&path, Limits::default()).unwrap();
    let reopened = mount(&store);
    assert_eq!(other(&store).unwrap_err().code, "conflict");
    drop(store);
    drop(reopened);
    let store = Store::open(&path, Limits::default()).unwrap();

    // The shared namespace enforces uniqueness on the append itself.
    // Force a crossed owner independently and verify startup also refuses it.
    let c = rusqlite::Connection::open(&path).unwrap();
    let duplicate = c
        .execute(
            "UPDATE durable_journal_facts SET mutation_id='first' WHERE mutation_id='second'",
            [],
        )
        .unwrap_err();
    assert_eq!(
        duplicate.sqlite_error().unwrap().extended_code,
        rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE
    );
    assert_eq!(
        c.execute(
            "UPDATE durable_journal_facts SET actor_k=actor_k+100 WHERE mutation_id='second'",
            []
        )
        .unwrap(),
        1
    );
    assert!(matches!(
        try_writer(&store),
        Err(connect_durable::Error::Conflict(_))
    ));
}
