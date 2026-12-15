//! The durable writer must bootstrap without a Session owner on its SQL
//! connection. Only a reader bound to the live roster may disclose the event.
use connect_durable::{Config, Durable};
use connect_protocol::{
    conversations::CreateRequest,
    events::{EventQuery, SnapshotQuery},
    session_control::SessionView,
    Limits, Operation, Outcome,
};
use connect_store::{
    runtime_transition_journal, RuntimeJournalEntry, RuntimeRoster, RuntimeRosterMember, Scope,
    Store,
};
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

fn roster(store: &Store, key: &str, cid: &str, owner: &str) -> RuntimeRoster {
    let room = store.membership_snapshot(key, cid).unwrap();
    let peer = room
        .participants
        .iter()
        .find(|m| m.identity_id != owner)
        .unwrap();
    RuntimeRoster {
        closed: false,
        codec_policy: None,
        record_retention: None,
        terminal_reason_code: None,
        record_connections: Vec::new(),
        counterpart_identity: peer.identity_id.clone(),
        session: SessionView {
            id: "session".into(),
            conversation_id: cid.into(),
            state: "active".into(),
            media: vec!["audio".into()],
            intent: None,
            capabilities_offer: None,
            codec_preferences: Vec::new(),
            is_main: true,
            revision: 1,
            topology_revision: 1,
            created_at: 1,
            updated_at: 1,
            ended_reason: None,
        },
        reconnect_deadline: None,
        initiator_identity: owner.into(),
        conversation_k: store.conversation_key(cid).unwrap().unwrap(),
        conversation_revision: room.revision,
        tenant: store.identity_durable_keys(owner).unwrap().tenant_id,
        members: room
            .participants
            .into_iter()
            .map(|member| RuntimeRosterMember {
                invitation: None,
                role: member.role.clone(),
                member,
                state: "present".into(),
                accepted: None,
            })
            .collect(),
    }
}

#[tokio::test]
async fn fresh_store_and_restart_preserve_session_audience_checks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let store = Store::initialize(&path, Limits::default()).unwrap();
    let owner = store.create_identity("owner").unwrap().id;
    let db = writer(&store);
    let tenant = store.identity_durable_keys(&owner).unwrap().tenant_id;
    let principal = owner.clone();
    let id = db
        .write(move |tx| {
            let tenant = tx.provision_tenant(&tenant)?;
            tx.provision_principal(tenant, &principal)
        })
        .await
        .unwrap()
        .value;
    store
        .record_identity_durable_keys(&owner, id.tenant().get(), id.get())
        .unwrap();
    let peer = store.create_identity("peer").unwrap().id;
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
    store.load_runtime_memberships().unwrap();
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
    db.close();
    drop(store);
    let store = Store::open(&path, Limits::default()).unwrap();
    let db = writer(&store);
    store.verify_durable_bindings().unwrap();
    store.load_runtime_memberships().unwrap();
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
    assert_eq!(
        read(&admin, &before).unwrap_err().code,
        "storage-unavailable"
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
    db.close();
}

#[tokio::test]
async fn store_and_session_reject_colliding_ids_in_both_directions_across_restart() {
    use connect_durable::session_journal::{Fact, Phase};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("namespace.sqlite3");
    let store = Store::initialize(&path, Limits::default()).unwrap();
    let owner = store.create_identity("owner").unwrap().id;
    let peer = store.create_identity("peer").unwrap().id;
    let mut db = writer(&store);
    let tenant = store.identity_durable_keys(&owner).unwrap().tenant_id;
    let principal = owner.clone();
    let who = db
        .write(move |tx| {
            let tenant = tx.provision_tenant(&tenant)?;
            tx.provision_principal(tenant, &principal)
        })
        .await
        .unwrap()
        .value;
    store
        .record_identity_durable_keys(&owner, who.tenant().get(), who.get())
        .unwrap();
    let key = store
        .issue(
            &owner,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap()
        .id;
    let create = |id: &str| {
        store.execute(
            &key,
            &Operation::Create {
                request_id: id.into(),
                request: CreateRequest::persistent(vec![peer.clone()]),
            },
        )
    };
    let private = move |id: &str| Fact {
        tenant_k: who.tenant().get(),
        actor_k: who.get(),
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
    let Outcome::Conversation(first) = create("first").unwrap() else {
        panic!("expected room")
    };
    db.write(move |tx| tx.append_session_facts(&[private("second")]))
        .await
        .unwrap();
    for restart in [false, true] {
        if restart {
            db.close();
            db = writer(&store);
        }
        assert!(matches!(
            db.write(move |tx| tx.append_session_facts(&[private("third"), private("first")]))
                .await,
            Err(connect_durable::Error::Conflict(_))
        ));
        assert_eq!(create("second").unwrap_err().code, "conflict");
        for (tenant, actor) in [
            (who.tenant().get() + 1, who.get()),
            (who.tenant().get(), who.get() + 1),
        ] {
            let mut forged = private("orphan");
            forged.tenant_k = tenant;
            forged.actor_k = actor;
            assert!(matches!(
                db.write(move |tx| tx.append_session_facts(&[forged])).await,
                Err(connect_durable::Error::Conflict(_))
            ));
        }
        let Outcome::Conversation(replayed) = create("first").unwrap() else {
            panic!("expected original room")
        };
        assert_eq!(replayed.id, first.id);
        assert!(db
            .read(move |r| r.session_original(who.tenant().get(), who.get(), "third"))
            .await
            .unwrap()
            .value
            .is_none());
    }
    create("third").unwrap();
    let successor = store
        .issue(
            &owner,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap()
        .id;
    let other = || {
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
        other().unwrap_err().code.as_str(),
        "conflict" | "busy" | "authority-busy"
    ));
    pending.wait().await.unwrap();
    assert_eq!(other().unwrap_err().code, "conflict");
    assert_eq!(create("simultaneous").unwrap_err().code, "conflict");
    db.close();
    let reopened = writer(&store);
    assert_eq!(other().unwrap_err().code, "conflict");
    reopened.close();

    // Recreate a historical, crossed owner independently of admission.
    // Startup must refuse both duplicate business IDs and unissued owners.
    let c = rusqlite::Connection::open(&path).unwrap();
    assert_eq!(
        c.execute(
            "UPDATE durable_journal_facts SET mutation_id='first' WHERE mutation_id='second'",
            []
        )
        .unwrap(),
        1
    );
    assert!(matches!(
        try_writer(&store),
        Err(connect_durable::Error::Conflict(_))
    ));
    assert_eq!(c.execute("UPDATE durable_journal_facts SET mutation_id='second',actor_k=actor_k+100 WHERE mutation_id='first'",[]).unwrap(),1);
    assert!(matches!(
        try_writer(&store),
        Err(connect_durable::Error::Conflict(_))
    ));
}
