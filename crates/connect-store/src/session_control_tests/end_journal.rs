//! Actual event-page authorization for a Session-scoped runtime original.
use super::*;
use crate::{
    runtime_journal::{offer, MARKER},
    RuntimeJournalEntry,
};

#[test]
fn the_terminal_operation_uses_the_original_actor_epoch_and_recipient_ceiling() {
    let f = Fixture::new();
    let _host = f.store.session_host_for_test();
    f.apply(0, f.invite());
    f.accept(1, 0);
    let actor = f.store.revalidate(&f.keys[1]).unwrap();
    let mut names = f.ids.clone();
    names.sort();
    let mut body = json!({
        "command_type":"session.end", "session_id":"main-session",
        "record_id":"end-record", "operation_id":"end-original",
        "state":"accepted", "accepted_revision":1, "session_subjects":names,
    });
    let cursor = f
        .store
        .conversation_snapshot(
            &f.keys[1],
            &f.cid,
            SnapshotQuery {
                page: None,
                limit: Some(100),
            },
        )
        .unwrap()
        .cursor;
    let entry = |revision: u64, data: &serde_json::Value| {
        RuntimeJournalEntry::operation(
            format!("rt-end-record-{revision}-0"),
            actor.identity_id.clone(),
            f.cid.clone(),
            if revision == 1 {
                "operation_accepted"
            } else {
                "operation_updated"
            }
            .into(),
            data.to_string(),
            revision,
            Some((f.pids[1].clone(), 1)),
        )
    };
    let accept = entry(1, &body);
    body.as_object_mut().unwrap().remove("session_subjects");
    body["state"] = json!("unknown");
    assert_eq!(
        f.store
            .append_runtime_journal(&[accept, entry(3, &body)])
            .unwrap(),
        2
    );
    let page = f
        .store
        .conversation_events(
            &f.keys[1],
            &f.cid,
            EventQuery {
                after: Some(cursor),
                limit: Some(100),
                ..Default::default()
            },
        )
        .unwrap();
    let items: Vec<_> = page
        .events
        .iter()
        .filter(|e| e.operation_id.as_deref() == Some("end-original"))
        .collect();
    assert_eq!(items.len(), 2);
    assert!(items
        .iter()
        .all(|e| e.session_id.as_deref() == Some("main-session") && e.connection_id.is_none()));
    assert!(!serde_json::to_string(&items)
        .unwrap()
        .contains("session_subjects"));

    let db = f.store.connection().unwrap();
    body[MARKER] = json!(true);
    let visible = |actor: &crate::Actor, epoch, data: &serde_json::Value| {
        offer::visible(&db, actor, &f.cid, &f.pids[1], epoch, data).unwrap_or(false)
    };
    assert!(visible(&actor, 1, &body));
    assert!(!visible(&actor, 2, &body));
    let mut narrowed = actor.clone();
    narrowed.scope.recipients = f.ids[..3].to_vec();
    assert!(!visible(&narrowed, 1, &body));
    narrowed.scope.recipients = vec!["*".into()];
    narrowed.scope.operations = vec!["operation.get".into(), "connection.end".into()];
    assert!(!visible(&narrowed, 1, &body));
    for (name, value) in [
        ("session_id", json!("sibling")),
        ("record_id", json!("sibling")),
        ("operation_id", json!("sibling")),
        ("connection_id", json!("main-session")),
        ("accepted_revision", json!(2)),
        ("command_type", json!("connection.end")),
        ("offer_subjects", json!([actor.identity_id])),
        ("replacement_subjects", json!([actor.identity_id])),
        ("control_binding", json!({})),
        ("control_memberships", json!([])),
        ("session_subjects", json!([actor.identity_id])),
    ] {
        let mut other = body.clone();
        other[name] = value;
        assert!(!visible(&actor, 1, &other), "accepted {name}");
    }
}
