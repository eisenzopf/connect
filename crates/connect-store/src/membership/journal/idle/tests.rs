use super::*;
use crate::{
    append_budget::measure, artifacts::bind_test_writer, conversation_control::IdleDecision, Scope,
};
use connect_protocol::conversations::{
    ConversationPolicy, ConversationState, CreateRequest, ListQuery,
};

fn setup() -> (tempfile::TempDir, Store, Arc<Durable>, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("expiry.sqlite3");
    let store = Store::initialize_owned_for_test(&path, Default::default()).unwrap();
    let writer = bind_test_writer(&store, &[]);
    crate::identity::test_installation(&path);
    let owner = store.create_identity("owner").unwrap();
    let key = store
        .issue(&owner.id, Scope::operator(), now() + 3600)
        .unwrap()
        .id;
    (dir, store, writer, key)
}
fn create(store: &Store, key: &str, id: &str) -> String {
    let mut request = CreateRequest::persistent(vec![]);
    request.policy = ConversationPolicy::Ephemeral;
    request.idle_close_secs = Some(10);
    let Outcome::Conversation(v) = store
        .execute(
            key,
            &Operation::Create {
                request_id: id.into(),
                request,
            },
        )
        .unwrap()
    else {
        panic!()
    };
    v.id
}

#[test]
fn idle_close_is_one_addressed_append_and_survives_restart() {
    let (_dir, store, writer, key) = setup();
    let at = now();
    let clock = crate::test_clock::Clock::at(at);
    let cid = create(&store, &key, "idle");
    assert_eq!(
        store.check_idle_conversation(&cid).unwrap(),
        IdleDecision::Later(at + 10)
    );
    let page = store.idle_deadlines_after(0).unwrap();
    assert_eq!(page.len(), 1);
    let address = page[0].0;
    assert_eq!(page[0], (address, cid.clone(), at + 10));
    clock.set(at + 10);
    let check = || store.check_idle_conversation(&cid).unwrap();
    assert_eq!(
        measure(&store, "room-idle", (1, 1), check),
        IdleDecision::Closed
    );
    let proof = {
        let c = store.connection().unwrap();
        let entry = membership_recovery(&c, 0)
            .unwrap()
            .into_iter()
            .find(|entry| entry.fact.is_idle_close())
            .unwrap();
        assert_eq!(entry.fact.conversation_k, Some(address));
        assert!(entry.seq > 0);
        let proof: (i64, [u8; 32]) = (entry.seq, Sha256::digest(&entry.fact.body).into());
        let grants = index(&c).unwrap();
        assert_eq!(grants.0.read().unwrap().rooms[&cid].idle_close, Some(proof));
        proof
    };
    assert_eq!(
        measure(&store, "room-idle-replay", (0, 0), check),
        IdleDecision::Inactive
    );
    assert!(store.idle_deadlines_after(0).unwrap().is_empty());
    assert!(store
        .list_conversations(&key, ListQuery::default())
        .unwrap()
        .conversations
        .is_empty());
    let path = store.path().to_owned();
    drop(store);
    drop(writer);
    let store = Store::open_owned_for_test(&path, Default::default()).unwrap();
    let _writer = bind_test_writer(&store, &[]);
    let mut query = ListQuery::default();
    query.filter.state = ConversationState::Closed;
    let rooms = store.list_conversations(&key, query).unwrap().conversations;
    assert_eq!(rooms.len(), 1);
    assert_eq!(rooms[0].id, cid);
    assert_eq!(rooms[0].closed_at, Some(at + 10));
    assert_eq!(rooms[0].reason.as_deref(), Some("idle timeout"));
    assert_eq!(rooms[0].revision, 1);
    let c = store.connection().unwrap();
    assert_eq!(room(&c, &cid).unwrap().key, address);
    let grants = index(&c).unwrap();
    assert_eq!(grants.0.read().unwrap().rooms[&cid].idle_close, Some(proof));
    let closed:(bool,i64,i64,i64,String)=c.query_row("SELECT closed,revision,closed_at,reason_code,reason FROM temp.conversations WHERE id=?1",[&cid],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).unwrap();
    assert_eq!(closed, (true, 1, at + 10, 0, "idle timeout".into()));
    assert_eq!(
        c.query_row("SELECT count(*) FROM main.conversations", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    drop(c);
    let next = create(&store, &key, "after-restart");
    assert!(room(&store.connection().unwrap(), &next).unwrap().key > address);
}

#[test]
fn idle_rollback_never_closes_or_publishes_a_room() {
    let (_dir, store, _writer, key) = setup();
    let at = now();
    let clock = crate::test_clock::Clock::at(at);
    let block = || {
        store.connection().unwrap().execute_batch(
        "CREATE TEMP TRIGGER reject_room BEFORE INSERT ON main.durable_journal_facts WHEN NEW.subject_kind=26 BEGIN SELECT RAISE(ABORT,'refuse'); END;").unwrap()
    };
    let release = || {
        store
            .connection()
            .unwrap()
            .execute_batch("DROP TRIGGER temp.reject_room")
            .unwrap()
    };
    block();
    let request = Operation::Create {
        request_id: "retry".into(),
        request: CreateRequest::persistent(Vec::new()),
    };
    assert!(store.execute(&key, &request).is_err());
    release();
    assert!(store
        .list_conversations(&key, ListQuery::default())
        .unwrap()
        .conversations
        .is_empty());
    assert!(store.execute(&key, &request).is_ok());
    let cid = create(&store, &key, "expires");
    clock.set(at + 12);
    block();
    assert!(store.check_idle_conversation(&cid).is_err());
    release();
    assert!(!room(&store.connection().unwrap(), &cid).unwrap().closed);
    assert_eq!(
        store.check_idle_conversation(&cid).unwrap(),
        IdleDecision::Closed
    );
}

#[test]
fn mounted_room_cursor_preserves_high_water_and_checks_current_scope() {
    let (_dir, store, _writer, key) = setup();
    let first = create(&store, &key, "first");
    let second = create(&store, &key, "second");
    let mut query = ListQuery {
        limit: Some(1),
        ..Default::default()
    };
    let page = store.list_conversations(&key, query.clone()).unwrap();
    assert_eq!(page.conversations[0].id, first);
    query.cursor = Some(page.next_cursor.unwrap());
    let _third = create(&store, &key, "third");
    let page = store.list_conversations(&key, query.clone()).unwrap();
    assert_eq!(page.conversations.len(), 1);
    assert_eq!(page.conversations[0].id, second);
    assert!(page.next_cursor.is_none());
    query.filter.state = ConversationState::Closed;
    assert!(store.list_conversations(&key, query).is_err());
}

/// A successor replays signed work before it installs the room directory. A
/// room opened through the journal has no parent row to read at that point.
#[test]
fn cold_replay_finds_a_journal_room_only_after_its_signed_opening() {
    use crate::identity::History;
    let (_dir, store, writer, key) = setup();
    let cid = create(&store, &key, "cold-room");
    let found = room(&store.connection().unwrap(), &cid).unwrap();
    let (tenant, address) = (found.tenant.clone(), found.key);
    let db = store.path().to_owned();
    drop(store);
    drop(writer);
    let c = Connection::open(&db).unwrap();
    assert!(!c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM main.conversations WHERE id=?1)",
            [&cid],
            |r| r.get::<_, bool>(0)
        )
        .unwrap());
    let (seq, owner): (i64, i64) = c
        .query_row(
            "SELECT seq,tenant_k FROM durable_journal_facts WHERE subject_kind=26 AND conversation_k=?1",
            [address],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let named = |key| crate::runtime_journal::conversation_id_in(&c, key);
    assert_eq!(named(address).unwrap().as_deref(), Some(cid.as_str()));
    assert_eq!(named(address + 1).unwrap(), None);
    let mut history = History::default();
    let at = (owner, address);
    assert!(!history.matches_room(&c, seq, &cid, &tenant, at).unwrap());
    let mut matches =
        |id: &str, tenant: &str, at| history.matches_room(&c, seq + 1, id, tenant, at).unwrap();
    assert!(matches(&cid, &tenant, at));
    assert!(!matches("conv_other", &tenant, at));
    assert!(!matches(&cid, "other-tenant", at));
    assert!(!matches(&cid, &tenant, (owner, address + 1)));
    assert!(!matches(&cid, &tenant, (owner + 1, address)));
    assert_eq!(
        c.execute(
            "UPDATE durable_journal_facts SET body=CAST(json_set(CAST(body AS TEXT),
             '$.opening.conversation.id','conv_other') AS BLOB) WHERE seq=?1",
            [seq],
        )
        .unwrap(),
        1
    );
    assert!(History::default()
        .matches_room(&c, seq + 1, "conv_other", &tenant, at)
        .is_err());
    assert!(named(address).is_err());
}

/// A seal proves which installation wrote an opening, not that its issuer
/// owns the addressed principal. Replay must refuse a sealed opening whose
/// issuer is another known identity, and say so as an error, not a miss.
#[test]
fn cold_replay_refuses_a_sealed_opening_from_the_wrong_issuer() {
    use crate::identity::History;
    let (_dir, store, writer, key) = setup();
    let other = store.create_identity("other").unwrap();
    let cid = create(&store, &key, "wrong-issuer");
    let found = room(&store.connection().unwrap(), &cid).unwrap();
    let (tenant, address) = (found.tenant.clone(), found.key);
    let db = store.path().to_owned();
    drop(store);
    let c = Connection::open(&db).unwrap();
    let (seq, owner, body): (i64, i64, Vec<u8>) = c
        .query_row(
            "SELECT seq,tenant_k,body FROM durable_journal_facts
             WHERE subject_kind=26 AND conversation_k=?1",
            [address],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    let replay = || History::default().matches_room(&c, seq + 1, &cid, &tenant, (owner, address));
    // Startup folds the same opening into the live room directory.
    // Exercise a fresh installation for every replay. A previous writer
    // refuses a second mount independently of the opening under test.
    let installation = writer.installation_id();
    drop(writer);
    let ids = connect_durable::IdCodec::new(&[3; 32]).unwrap();
    let starts = || Store::open_owned_for_test(&db, Default::default()).map(drop);
    let sealed = |opening: &serde_json::Value| {
        let mut canonical = serde_json::json!(["room-opening/v1", opening]);
        canonical.sort_all_objects();
        let seal = ids.close_witness(&installation, &serde_json::to_vec(&canonical).unwrap());
        let body = serde_json::to_vec(&serde_json::json!({"opening":opening,"seal":seal})).unwrap();
        c.execute(
            "UPDATE durable_journal_facts SET body=?1 WHERE seq=?2",
            rusqlite::params![body, seq],
        )
        .unwrap();
    };
    let mut opening = serde_json::from_slice::<serde_json::Value>(&body).unwrap()["opening"].take();
    // Control: sealing the original facts again here is accepted.
    sealed(&opening);
    assert!(replay().unwrap());
    starts().unwrap();
    // The right issuer and keys, naming a tenant the issuer is not in. Every
    // part of the opening and the question agree on that tenant.
    let mut elsewhere = opening.clone();
    elsewhere["conversation"]["tenant_id"] = "tnt_elsewhere".into();
    elsewhere["request"]["tenant_id"] = "tnt_elsewhere".into();
    sealed(&elsewhere);
    assert!(
        History::default()
            .matches_room(&c, seq + 1, &cid, "tnt_elsewhere", (owner, address))
            .is_err(),
        "a sealed opening moved its issuer to another tenant"
    );
    assert!(
        starts().is_err(),
        "startup moved the issuer to another tenant"
    );
    let issuer = opening["issuer"].as_str().unwrap().to_owned();
    assert_ne!(issuer, other.id);
    // Same principal, recipients and address, so only the issuer is wrong.
    opening["issuer"] = other.id.clone().into();
    opening["addresses"][0]["identity"] = other.id.clone().into();
    opening["conversation"]["participants"][0]["identity_id"] = other.id.clone().into();
    opening["request"]["initial_participants"][0]["identity_id"] = other.id.clone().into();
    assert!(!opening.to_string().contains(&issuer));
    sealed(&opening);
    assert!(
        replay().is_err(),
        "a sealed opening from the wrong issuer recovered its room"
    );
    assert!(
        starts().is_err(),
        "startup opened a room for the wrong issuer"
    );
}

/// A room created before the owner was installed has a row. That row decides
/// its address: the same name in another tenant or under another key is not it.
#[test]
fn cold_replay_compares_a_stored_room_with_its_exact_address() {
    use crate::identity::History;
    let dir = tempfile::tempdir().unwrap();
    let store = Store::initialize(&dir.path().join("stored.sqlite3"), Default::default()).unwrap();
    let alice = store.create_identity("alice").unwrap().id;
    // Import an address from before the journal owner existed. Running
    // Create now would either require a host or produce a journal opening.
    let cid = String::from("stored-room");
    super::super::parent_schema::seed_prior_room(&store, &cid, &alice, None, false);
    let c = store.connection().unwrap();
    let (tenant, address): (String, i64) = c
        .query_row(
            "SELECT tenant_id,conversation_k FROM main.conversations WHERE id=?1",
            [&cid],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let matches = |tenant: &str, address| {
        History::default()
            .matches_room(&c, 1, &cid, tenant, (1, address))
            .unwrap()
    };
    assert!(matches(&tenant, address));
    assert!(!matches("tnt_elsewhere", address));
    assert!(!matches(&tenant, address + 1));
}
