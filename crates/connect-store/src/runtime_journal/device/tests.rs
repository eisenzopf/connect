use super::*;
use serde_json::json;

#[test]
fn admission_projection_is_typed_and_never_a_replacement() {
    let accepted = json!({
        "operation_id":"signed-7","record_id":"record-7","session_id":"session",
        "connection_id":"connection-7","command_type":"connection.offer",
        "accepted_revision":1,"state":"accepted", "offer_subjects":["guest","owner"]
    });
    let entry = |data: &serde_json::Value| {
        RuntimeJournalEntry::operation(
            "rt-record-7-1-0".into(),
            "owner".into(),
            "room".into(),
            "operation_accepted".into(),
            data.to_string(),
            1,
            Some(("p".into(), 4)),
        )
    };
    let projected = project(&entry(&accepted)).unwrap().unwrap();
    assert_eq!(projected.epoch, 4);
    assert_eq!(projected.recipient, "owner");
    let data: serde_json::Value = serde_json::from_str(&projected.data_json).unwrap();
    assert_eq!(data["runtime_operation"], true);
    for (key, value) in [
        ("record_id", json!("record-8")),
        ("state", json!("completed")),
        ("command_type", json!("stream.subscribe")),
        ("accepted_revision", json!(2)),
        ("offer_subjects", json!(["guest"])),
        ("offer_subjects", json!(["owner", "owner"])),
        ("offer_subjects", json!(["owner", "guest"])),
        ("extra", json!("unrecognized field")),
    ] {
        let mut bad = accepted.clone();
        bad[key] = value;
        assert!(project(&entry(&bad)).is_err(), "{key}");
    }
    let mut replacement = accepted;
    replacement["command_type"] = json!("connection.replace");
    assert!(project(&entry(&replacement)).unwrap().is_none());
}

#[test]
fn connection_projection_is_sealed_and_only_the_issuer_knows_the_operation() {
    let state = ConnectionState {
        connection_id: "connection-7".into(),
        session_id: "session".into(),
        participant_id: "p".into(),
        membership_epoch: 4,
        endpoint_id: "endpoint".into(),
        device_id: "device".into(),
        generation: 1,
        revision: 1,
        stream_revision: Some(1),
        state: "ready".into(),
        replaces: None,
    };
    let mut data = json!({
        "source_kind":"session","source_id":"session","session_id":"session",
        "connection_id":"connection-7","identity_id":"owner","participant_id":"p",
        "connection":state,
    });
    let event = |recipient: &str, data: &serde_json::Value| {
        RuntimeJournalEntry::operation(
            "evt_address".into(),
            recipient.into(),
            "room".into(),
            "connection_ready".into(),
            data.to_string(),
            1,
            Some((if recipient == "owner" { "p" } else { "other" }.into(), 4)),
        )
    };
    let source =
        json!({"kind":"connect-native-runtime","correlation_id":"connection-7"}).to_string();
    let read = |recipient: &str, data: &serde_json::Value| {
        project(&event(recipient, data).connection(source.clone()))
    };
    assert!(project(&event("guest", &data)).unwrap().is_none());
    assert!(read("guest", &data).unwrap().is_some());
    assert!(read("owner", &data).is_err());
    data["operation_id"] = json!("signed-7");
    assert!(read("guest", &data).is_err());
    assert!(read("owner", &data).unwrap().is_some());
    data["connection"]["unexpected"] = json!(true);
    assert!(read("owner", &data).is_err());
}
