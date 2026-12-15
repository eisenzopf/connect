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
    .unwrap()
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
