//! Independent storage observations after SDK completion, refusal or recovery.
use super::{Fixture, Value};
use rusqlite::{params, Connection, OpenFlags};

/// Count by logical mutation and also by message ID under any mutation.
/// A legacy dual write, a duplicate with a different key or an unsealed
/// replacement must fail even if the public response still looks correct.
fn original(f: &Fixture, mutation: &str, message: Option<&str>) -> Option<Value> {
    let db =
        Connection::open_with_flags(&f.config.database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let legacy: i64 = db
        .query_row(
            "SELECT (SELECT count(*) FROM operations WHERE operation_id=?1)
              + (SELECT count(*) FROM messages WHERE id=?2)",
            params![mutation, message],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(legacy, 0, "retired writes for {mutation}");
    let mut statement = db
        .prepare(
            "SELECT seq, subject_kind, mutation_id, original_seq, terminal, body
           FROM durable_journal_facts
          WHERE mutation_id=?1 OR CASE WHEN subject_kind=21 THEN
                json_extract(CAST(body AS TEXT), '$.change.message')=?2 ELSE 0 END",
        )
        .unwrap();
    let mut rows = statement.query(params![mutation, message]).unwrap();
    let row = rows.next().unwrap()?;
    let seq: i64 = row.get(0).unwrap();
    assert_eq!(
        row.get::<_, i64>(1).unwrap(),
        if message.is_some() { 21 } else { 28 }
    );
    assert_eq!(row.get::<_, String>(2).unwrap(), mutation);
    assert_eq!(row.get::<_, i64>(3).unwrap(), seq);
    assert!(row.get::<_, bool>(4).unwrap());
    let body: Vec<u8> = row.get(5).unwrap();
    assert!(
        rows.next().unwrap().is_none(),
        "duplicate original for {mutation}"
    );
    f.server
        .store
        .verify_sdk_original_for_test(seq, &body)
        .unwrap();
    Some(serde_json::from_slice(&body).unwrap())
}

pub(super) fn absent(f: &Fixture, mutation: &str, message: Option<&str>) {
    assert!(
        original(f, mutation, message).is_none(),
        "unexpected original for {mutation}"
    );
}

pub(super) fn identity(f: &Fixture, mutation: &str, alias: &str, target: &str) {
    let envelope = original(f, mutation, None).expect("missing signed Identity issuance");
    let decision = &envelope["decision"];
    assert_eq!(decision["tenant"], "tnt_default");
    assert_eq!(decision["owner"], f.client.identity_id);
    assert_eq!(decision["id"], mutation);
    assert_eq!(decision["kind"], "identity.provision");
    let outcome = &decision["outcome"];
    assert_eq!(outcome["kind"], "identity");
    assert_eq!(outcome["identity_id"], target);
    assert_eq!(outcome["alias"], alias);
    assert_eq!(outcome["revoked"], false);
    assert_eq!(decision["person"]["id"], target);
    assert_eq!(decision["person"]["alias"], alias);
}

pub(super) fn message(
    f: &Fixture,
    cid: &str,
    sender: &str,
    recipient: &str,
    mutation: &str,
    id: &str,
    text: &str,
) {
    let envelope = original(f, mutation, Some(id)).expect("missing signed Message original");
    let change = &envelope["change"];
    assert_eq!(change["tenant_name"], "tnt_default");
    assert_eq!(change["actor"]["identity"], sender);
    assert_eq!(change["message"], id);
    assert_eq!(change["publish"], true);
    let op = &change["operation"];
    assert_eq!(op["op"], "send");
    assert_eq!(op["request_id"], mutation);
    assert_eq!(op["conversation_id"], cid);
    assert_eq!(op["message"]["msg_id"], id);
    assert_eq!(op["message"]["body"], text);
    assert_eq!(op["message"]["to"], serde_json::json!([recipient]));
}
