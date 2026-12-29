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

pub(crate) fn absent(f: &Fixture, mutation: &str, message: Option<&str>) {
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

/// The one sealed original of a message, sent into `cid` by `mutation`.
pub(crate) fn sent(f: &Fixture, cid: &str, mutation: &str, id: &str) -> Value {
    let envelope = original(f, mutation, Some(id)).expect("missing signed Message original");
    let change = &envelope["change"];
    assert_eq!(change["tenant_name"], "tnt_default");
    assert_eq!(change["message"], id);
    assert_eq!(change["publish"], true);
    let op = &change["operation"];
    assert_eq!(op["op"], "send");
    assert_eq!(op["request_id"], mutation);
    assert_eq!(op["conversation_id"], cid);
    assert_eq!(op["message"]["msg_id"], id);
    envelope
}

/// No mutation of any name may have stored this message.
pub(crate) fn message_absent(f: &Fixture, id: &str) {
    absent(f, id, Some(id));
}

/// How many facts one caller-named mutation left in the journal.
pub(crate) fn mutations(f: &Fixture, mutation: &str) -> u64 {
    Connection::open_with_flags(&f.config.database, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .unwrap()
        .query_row(
            "SELECT count(*) FROM durable_journal_facts WHERE mutation_id=?1",
            [mutation],
            |row| row.get(0),
        )
        .unwrap()
}

/// Everything that one caller-named mutation left in the journal, oldest
/// first: its acceptance, each attempt on the media and its answer.
pub(crate) fn changes(f: &Fixture, mutation: &str) -> Vec<Value> {
    let db =
        Connection::open_with_flags(&f.config.database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let mut query = db
        .prepare(
            "SELECT x.body FROM durable_journal_facts a JOIN durable_journal_facts x
             ON x.original_seq=a.seq WHERE a.mutation_id=?1 AND a.seq=a.original_seq ORDER BY x.seq",
        )
        .unwrap();
    let rows = query
        .query_map([mutation], |row| row.get::<_, Vec<u8>>(0))
        .unwrap();
    rows.map(|body| {
        let mut envelope: Value = serde_json::from_slice(&body.unwrap()).unwrap();
        envelope["change"].take()
    })
    .collect()
}

/// One message sent over a data stream: a single completed command with a
/// single effect, and a single stored message that holds exactly `expected`.
pub(crate) fn native_data(
    f: &Fixture,
    credential: &str,
    cid: &str,
    (operation, connection, id): (&str, &str, &str),
    expected: &[u8],
) {
    use base64::Engine;
    use connect_protocol::transitions::{OperationAction, OperationState};
    let actor = f.server.store.authenticate(credential).unwrap();
    let get = OperationAction::Get {
        operation_id: operation.into(),
    };
    let record = f
        .server
        .store
        .execute_operation_action(&actor.credential_id, get)
        .unwrap();
    assert_eq!(mutations(f, operation), 1);
    assert_eq!(record.command_type, "message.send");
    assert_eq!(record.connection_id.as_deref(), Some(connection));
    assert_eq!(record.state, OperationState::Completed);
    assert_eq!(record.effects.len(), 1);
    let envelope = sent(f, cid, &format!("native_data_{}", record.record_id), id);
    assert_eq!(envelope["change"]["native_record"], record.record_id);
    let message = &envelope["change"]["operation"]["message"];
    let body = message["body"].as_str().unwrap();
    let bytes = match message["body_encoding"].as_str().unwrap() {
        "base64" => base64::engine::general_purpose::STANDARD
            .decode(body)
            .unwrap(),
        encoding => {
            assert_eq!(encoding, "utf8");
            assert!(std::str::from_utf8(expected).is_ok());
            body.as_bytes().to_vec()
        }
    };
    assert_eq!(bytes, expected);
}

pub(crate) fn message(
    f: &Fixture,
    cid: &str,
    sender: &str,
    recipient: &str,
    mutation: &str,
    id: &str,
    text: &str,
) {
    let envelope = sent(f, cid, mutation, id);
    let change = &envelope["change"];
    assert_eq!(change["actor"]["identity"], sender);
    let message = &change["operation"]["message"];
    assert_eq!(message["body"], text);
    assert_eq!(message["to"], serde_json::json!([recipient]));
}
