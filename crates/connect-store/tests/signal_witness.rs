//! Real Store bootstrap, with the exact installed triggers exercised in a
//! private SQLite copy. The writer boundary remains installed on the original.
use connect_protocol::Limits;
use connect_store::Store;
use rusqlite::{params, Connection};
use serde_json::json;

#[test]
fn signal_schema_accepts_only_opaque_intents_and_tone_free_receive_facts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    let store = Store::initialize_owned_for_test(&path, Limits::default()).unwrap();
    let database = Connection::open(&path).unwrap();
    let copy = Connection::open_in_memory().unwrap();
    copy.execute_batch(
        "CREATE TABLE operations (record_id TEXT, command_type TEXT, digest TEXT, intent_json TEXT);
         CREATE TABLE received_dtmf_sources (operation_record_id TEXT, observation_id TEXT, observation_json TEXT);",
    )
    .unwrap();
    for name in ["signal_intent_evidence", "received_signal_evidence"] {
        let ddl: String = database
            .query_row(
                "SELECT sql FROM sqlite_schema WHERE type='trigger' AND name=?1",
                [name],
                |row| row.get(0),
            )
            .unwrap();
        copy.execute_batch(&ddl).unwrap();
    }
    let insert = |id, digest: &str, intent: &str| {
        copy.execute(
            "INSERT INTO operations VALUES(?1, 'dtmf.send', ?2, ?3)",
            params![id, digest, intent],
        )
    };
    let receipt = r#"{"witness":"dtmf-received-v1"}"#;
    let signed = r#"{"witness":"dtmf-signed-v1"}"#;
    let digest = "a".repeat(64);
    assert_eq!(insert("signed", &digest, signed).unwrap(), 1);
    assert_eq!(insert("received", &digest, receipt).unwrap(), 1);
    for intent in [
        r#"{"digits":"1234"}"#,
        r#"{"witness":"dtmf-signed-v1","digits":"5"}"#,
        r#"{"witness":"dtmf-signed-v1","future":{"sensitive":"5"}}"#,
        r#"{"witness":"dtmf-received-v1","observation":{"digits":"9"}}"#,
        r#"{"witness":"dtmf-received-v1","source":{"rtp":{"event":5}}}"#,
    ] {
        let denied = insert("rejected", &digest, intent).unwrap_err();
        assert_eq!(
            denied.sqlite_error().unwrap().extended_code,
            rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER
        );
    }
    assert!(insert("invalid", &"g".repeat(64), signed).is_err());
    let id = format!("obs_{digest}");
    let receive = |op: &str, reference: &str, metadata: &serde_json::Value| {
        copy.execute(
            "INSERT INTO received_dtmf_sources VALUES(?1,?2,?3)",
            params![op, reference, metadata.to_string()],
        )
    };
    let timing = json!({"observation_id":id,"kind":"rfc4733",
                        "received_at":"2026-12-14T19:00:00Z","duration_ms":237,
                        "rtp":{"ssrc":3,"payload_type":101,"clock_rate_hz":8000,
                               "rtp_timestamp":1,"extended_timestamp":1,"last_segment_timestamp":1,
                               "duration_samples":1896,"start_observed":true}});
    assert_eq!(receive("received", &id, &timing).unwrap(), 1);
    assert!(receive("signed", &id, &timing).is_err());
    assert!(receive("received", "adapter-5-101-8000", &timing).is_err());
    let info = json!({"observation_id":id,"kind":"sip-info","received_at":"2026-12-14T19:00:00.123456789Z",
                      "duration_ms":100,"rtp":null});
    assert_eq!(receive("received", &id, &info).unwrap(), 1);
    for (key, invalid) in [
        ("kind", json!("unknown")),
        ("kind", json!("sip-info")),
        ("observation_id", json!(format!("obs_{}", "b".repeat(64)))),
        ("received_at", json!({"digits":"5"})),
        ("received_at", json!("1234")),
        ("digits", json!("5")),
        ("duration_ms", json!({"digits":"5"})),
        ("duration_ms", json!("237")),
        ("rtp", json!(null)),
    ] {
        let mut raw = timing.clone();
        raw[key] = invalid;
        assert!(receive("received", &id, &raw).is_err(), "{key}");
    }
    for key in timing["rtp"].as_object().unwrap().keys() {
        let mut raw = timing.clone();
        raw["rtp"][key] = json!({"event":5});
        assert!(receive("received", &id, &raw).is_err(), "{key}");
        let mut missing = timing.clone();
        missing["rtp"].as_object_mut().unwrap().remove(key);
        assert!(receive("received", &id, &missing).is_err(), "{key}");
    }
    let mut raw = timing.clone();
    raw["rtp"]["event"] = json!(5);
    assert!(receive("received", &id, &raw).is_err());
    let mut raw = timing;
    raw["rtp"]["start_observed"] = json!(1);
    assert!(receive("received", &id, &raw).is_err());
    drop(database);
    drop(store);
    Store::open_owned_for_test(&path, Limits::default()).unwrap();
}
