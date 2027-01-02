use super::*;
use connect_protocol::conversations::CreateRequest;

thread_local! {
    static SQL: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

#[test]
fn resident_route_requires_the_current_open_tenant_without_sql() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("room.sqlite3"), Default::default())
            .unwrap();
    let alice = store.create_identity("alice").unwrap().id;
    let bob = store.create_identity("bob").unwrap().id;
    let key = store
        .issue(&alice, crate::Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    let create = Operation::Create {
        request_id: "first".into(),
        request: CreateRequest::persistent(vec![bob.clone()]),
    };
    let Outcome::Conversation(room) = store.execute(&key, &create).unwrap() else {
        panic!()
    };
    let _writer = crate::artifacts::bind_test_writer(&store, &[&alice, &bob]);
    let mut c = store.connection().unwrap();
    SQL.set(0);
    c.trace(Some(|_| SQL.set(SQL.get() + 1)));
    let check = |id: &str, tenant: &str| resident(&c)?.require_open_room(id, tenant);
    check(&room.id, &room.tenant_id).unwrap();
    assert_eq!(
        check("missing", &room.tenant_id).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(check(&room.id, "foreign").unwrap_err().code, "forbidden");
    close_for_test(&c, &room.id);
    assert_eq!(
        check(&room.id, &room.tenant_id).unwrap_err().code,
        "forbidden"
    );
    c.trace(None);
    assert_eq!(SQL.get(), 0);
}

#[test]
fn resident_route_rejects_an_open_bootstrap_row_without_its_writer() {
    let mut c = Connection::open_in_memory().unwrap();
    c.execute_batch(
        "CREATE TABLE conversations(id TEXT,tenant_id TEXT,closed INTEGER);
         INSERT INTO conversations VALUES ('room','tenant',0);",
    )
    .unwrap();
    SQL.set(0);
    c.trace(Some(|_| SQL.set(SQL.get() + 1)));
    let result = resident(&c).and_then(|rooms| rooms.require_open_room("room", "tenant"));
    c.trace(None);
    assert_eq!(result.unwrap_err().code, "storage-unavailable");
    assert_eq!(SQL.get(), 0);
}
