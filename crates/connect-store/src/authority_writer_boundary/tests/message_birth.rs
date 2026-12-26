use super::*;
use connect_protocol::{conversations::CreateRequest, messages::MessageDraft, Operation, Outcome};

fn insert(c: &Connection, f: &Fixture, cid: &str, id: &str) -> rusqlite::Result<usize> {
    c.execute("INSERT INTO messages(id,conversation_id,sender,body,audience_mode,sender_participant_id,content_type,body_encoding,accepted_at) SELECT ?1,?2,?3,'new body','explicit',participant_id,'text/plain','utf8',?4 FROM participants WHERE conversation_id=?2 AND identity_id=?3",
        rusqlite::params![id,cid,f.identity,crate::now()])
}
fn matched(c: &Connection, id: &str, cid: &str) -> bool {
    c.query_row(
        &format!("SELECT {MESSAGE_BIRTH_FUNCTION}(?1,?2)"),
        [id, cid],
        |row| row.get::<_, bool>(0),
    )
    .unwrap()
}

fn conversation(store: &Store, key: &str, name: &str) -> String {
    let Outcome::Conversation(value) = store
        .execute(
            key,
            &Operation::Create {
                request_id: name.into(),
                request: CreateRequest::persistent(vec![]),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    value.id
}
fn send(store: &Store, key: &str, cid: &str, name: &str, draft: MessageDraft) -> String {
    let Outcome::Accepted { message_id, .. } = store
        .execute(
            key,
            &Operation::Send {
                request_id: name.into(),
                conversation_id: cid.into(),
                message: draft,
            },
        )
        .unwrap()
    else {
        panic!()
    };
    message_id
}
/// The committed message the conversation's own history command returns.
fn history(store: &Store, key: &str, cid: &str) -> Vec<(String, String)> {
    let Outcome::History { messages, .. } = store
        .execute(
            key,
            &Operation::History {
                conversation_id: cid.into(),
                after: None,
                limit: 100,
            },
        )
        .unwrap()
    else {
        panic!("expected history")
    };
    messages
        .into_iter()
        .map(|message| (message.id, message.body))
        .collect()
}

#[test]
fn new_message_append_never_waits_for_or_invalidates_original_conversation_read() {
    // This one is about the public command, so it runs with the Session owner
    // every serving process has. The message is a signed fact, not a row.
    let directory = tempfile::tempdir().unwrap();
    let store = Store::initialize_owned_for_test(
        &directory.path().join("state.sqlite3"),
        Limits::default(),
    )
    .unwrap();
    let person = store.create_identity("message-birth-public").unwrap().id;
    let key = store
        .issue(&person, Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    let cid = conversation(&store, &key, "conversation");
    let read = store
        .try_acquire_authority(&[AuthorityScope::conversation(&cid, AuthorityMode::Read).unwrap()])
        .unwrap();
    let before = store.authority.test_admission_attempts();
    let original = || MessageDraft::text_all("one original body");
    let id = send(&store, &key, &cid, "original-message", original());
    assert_eq!(store.authority.test_admission_attempts(), before);
    assert!(read.covers(&[AuthorityScope::conversation(&cid, AuthorityMode::Read).unwrap()]));
    let c = store.connection().unwrap();
    assert!(
        !matched(&c, &id, &cid),
        "a public send leaves no birth permit behind"
    );
    // No SQL row exists for a raw writer to change or delete.
    for table in ["messages", "message_audiences"] {
        let rows: u64 = c
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(rows, 0, "{table}");
    }
    drop(c);
    let once = vec![(id.clone(), "one original body".to_owned())];
    assert_eq!(history(&store, &key, &cid), once);
    // Same original request remains idempotent without inventing a new audience.
    assert_eq!(send(&store, &key, &cid, "original-message", original()), id);
    assert_eq!(history(&store, &key, &cid), once);
}

#[test]
fn live_message_birth_rejects_commit_and_read_only_or_autocommit_admission() {
    let f = Fixture::new("message-birth-commit");
    let cid = f.room("conversation", &[]);
    let c = f.store.connection().unwrap();
    assert!(f
        .store
        .authority_writer_boundary
        .new_message_birth(&c, "fresh", &cid)
        .is_err());
    c.execute_batch("BEGIN DEFERRED").unwrap();
    let _: u64 = c
        .query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0))
        .unwrap();
    assert!(
        f.store
            .authority_writer_boundary
            .new_message_birth(&c, "fresh", &cid)
            .is_err(),
        "SQLite can commit read-only transactions without calling commit_hook"
    );
    c.execute_batch("COMMIT").unwrap();
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    let birth = f
        .store
        .authority_writer_boundary
        .new_message_birth(&c, "fresh", &cid)
        .unwrap();
    insert(&c, &f, &cid, "fresh").unwrap();
    assert!(matched(&c, "fresh", &cid));
    assert!(
        c.execute_batch("COMMIT").is_err(),
        "actual SQL COMMIT must reject a live permit"
    );
    assert!(c.is_autocommit());
    assert!(!matched(&c, "fresh", &cid));
    assert_eq!(
        c.query_row(
            "SELECT COUNT(*) FROM messages WHERE id='fresh'",
            [],
            |row| row.get::<_, u64>(0)
        )
        .unwrap(),
        0
    );
    drop(birth);
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(
        insert(&c, &f, &cid, "fresh").is_err(),
        "same SQL Unit cannot inherit the rolled-back permit"
    );
    c.execute_batch("ROLLBACK").unwrap();
}

#[test]
fn rollback_invalidates_message_nonce_and_stale_drop_cannot_clear_successor() {
    let f = Fixture::new("message-birth-rollback");
    let cid = f.room("conversation", &[]);
    let c = f.store.connection().unwrap();
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    let old = f
        .store
        .authority_writer_boundary
        .new_message_birth(&c, "fresh", &cid)
        .unwrap();
    c.execute_batch("ROLLBACK").unwrap();
    assert!(!matched(&c, "fresh", &cid));
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    let new = f
        .store
        .authority_writer_boundary
        .new_message_birth(&c, "fresh", &cid)
        .unwrap();
    assert!(matched(&c, "fresh", &cid));
    drop(old);
    assert!(
        matched(&c, "fresh", &cid),
        "stale Drop must not clear the successor nonce"
    );
    insert(&c, &f, &cid, "fresh").unwrap();
    drop(new);
    assert!(!matched(&c, "fresh", &cid));
    c.execute_batch("COMMIT").unwrap();
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(c.execute("INSERT INTO message_audiences SELECT 'fresh',?1,participant_id,membership_epoch,'sender' FROM participants WHERE conversation_id=?1 AND identity_id=?2",rusqlite::params![cid,f.identity]).is_err(),"a new transaction cannot extend the now-old parent without Write");
    c.execute_batch("ROLLBACK").unwrap();
}

#[test]
fn message_birth_is_exact_connection_namespace_and_never_an_old_parent_or_replace_permit() {
    let f = Fixture::new("message-birth-exact");
    let peer = f.store.create_identity("message-birth-peer").unwrap().id;
    let cid = f.room("conversation", &[&peer]);
    let other_cid = f.room("other-conversation", &[]);
    // One committed message, so its original audience is already closed.
    let old = "old-message".to_owned();
    {
        let c = f.store.connection().unwrap();
        c.execute_batch("BEGIN IMMEDIATE").unwrap();
        let birth = f
            .store
            .authority_writer_boundary
            .new_message_birth(&c, &old, &cid)
            .unwrap();
        insert(&c, &f, &cid, &old).unwrap();
        drop(birth);
        c.execute_batch("COMMIT").unwrap();
    }
    let foreign = Fixture::new("message-birth-foreign");
    let c = f.store.connection().unwrap();
    let other = foreign.store.connection().unwrap();
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(f
        .store
        .authority_writer_boundary
        .new_message_birth(&other, "fresh", &cid)
        .is_err());
    assert!(f
        .store
        .authority_writer_boundary
        .new_message_birth(&c, &old, &cid)
        .is_err());
    let birth = f
        .store
        .authority_writer_boundary
        .new_message_birth(&c, "fresh", &cid)
        .unwrap();
    assert!(
        insert(&c, &f, &other_cid, "fresh").is_err(),
        "wrong CID cannot borrow the permit"
    );
    assert!(c.execute("INSERT INTO message_audiences SELECT ?1,?2,participant_id,membership_epoch,'recipient' FROM participants WHERE conversation_id=?2 AND identity_id=?3",rusqlite::params![old,cid,peer]).is_err(),"an old parent cannot gain another audience through a new namespace permit");
    assert!(c.execute("INSERT OR REPLACE INTO messages SELECT sequence,id,conversation_id,sender,'replacement',sender_participant_id,content_type,body_encoding,label,in_reply_to_msg_id,accepted_at,audience_mode FROM messages WHERE id=?1",[&old]).is_err(),"REPLACE victims keep their original writer footprint");
    insert(&c, &f, &cid, "fresh").unwrap();
    drop(birth);
    c.execute_batch("COMMIT").unwrap();
    other.execute_batch("ROLLBACK").unwrap();
    drop(c);
    drop(other);
    let raw = Connection::open(f.store.path()).unwrap();
    assert!(insert(&raw, &f, &cid, "raw-unregistered").is_err());
}

#[test]
fn new_message_guard_schema_requires_current_version_and_never_converts_previous() {
    let f = Fixture::new("message-birth-schema");
    let expected = crate::SCHEMA_VERSION;
    let c = f.store.connection().unwrap();
    let version: u32 = c
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, expected);
    c.pragma_update(None, "user_version", expected - 1).unwrap();
    drop(c);
    assert_eq!(
        Store::open_administration(f.store.path(), Limits::default())
            .err()
            .unwrap()
            .code,
        "unsupported-schema"
    );
    let c = f.store.connection().unwrap();
    assert_eq!(
        c.pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))
            .unwrap(),
        expected - 1
    );
}

#[test]
fn savepoint_restore_of_old_parent_keeps_original_sql_unit_writer_pinned() {
    let f = Fixture::new("message-birth-savepoint");
    let cid = f.room("conversation", &[]);
    {
        let c = f.store.connection().unwrap();
        c.execute_batch("BEGIN IMMEDIATE").unwrap();
        let birth = f
            .store
            .authority_writer_boundary
            .new_message_birth(&c, "old-parent", &cid)
            .unwrap();
        insert(&c, &f, &cid, "old-parent").unwrap();
        drop(birth);
        c.execute_batch("COMMIT").unwrap();
        c.execute_batch("BEGIN IMMEDIATE; SAVEPOINT original_parent")
            .unwrap();
        assert!(c
            .execute("DELETE FROM messages WHERE id='old-parent'", [])
            .is_err());
        c.execute_batch("ROLLBACK").unwrap();
    }
    let scope = AuthorityScope::conversation(&cid, AuthorityMode::Write).unwrap();
    let writer = f.store.try_acquire_authority(&[scope.clone()]).unwrap();
    let c = f.store.connection_with_authority(&writer).unwrap();
    c.execute_batch("BEGIN IMMEDIATE; SAVEPOINT original_parent")
        .unwrap();
    c.execute("DELETE FROM messages WHERE id='old-parent'", [])
        .unwrap();
    let birth = f
        .store
        .authority_writer_boundary
        .new_message_birth(&c, "old-parent", &cid)
        .unwrap();
    c.execute_batch("ROLLBACK TO original_parent").unwrap();
    assert!(matched(&c, "old-parent", &cid));
    // Savepoint rollback can resurrect an old parent only after its real
    // deletion writer was bound. That exact Arc stays pinned by this Unit.
    drop(writer);
    assert_eq!(
        f.store
            .try_acquire_authority(&[scope.read_scope()])
            .unwrap_err()
            .code,
        "authority-busy"
    );
    c.execute(
        "UPDATE messages SET body='guarded restored old body' WHERE id='old-parent'",
        [],
    )
    .unwrap();
    drop(birth);
    c.execute_batch("RELEASE original_parent; COMMIT").unwrap();
    drop(c);
    assert!(f.store.try_acquire_authority(&[scope.read_scope()]).is_ok());
}
