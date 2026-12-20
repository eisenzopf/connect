//! Without a Session owner a command refuses; it never writes a second way.
use crate::{Limits, Scope, Store};
use connect_protocol::{
    conversations::CreateRequest, messages::MessageDraft, tasks::*, Operation, Outcome,
};

const RETIRED: [&str; 14] = [
    "conversations",
    "participants",
    "membership_invitations",
    "history_shares",
    "messages",
    "message_audiences",
    "journal",
    "operations",
    "tasks",
    "task_events",
    "task_requests",
    "task_claims",
    "task_replies",
    "task_effects",
];
fn rows(store: &Store) -> Vec<i64> {
    let c = store.connection().unwrap();
    RETIRED
        .iter()
        .map(|t| {
            c.query_row(&format!("SELECT COUNT(*) FROM main.{t}"), [], |r| r.get(0))
                .unwrap()
        })
        .collect()
}

#[test]
fn new_commands_refuse_and_record_nothing_until_an_owner_is_installed() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap();
    let one = store.create_identity("one").unwrap().id;
    let key = store
        .issue(&one, Scope::operator(), crate::now() + 600)
        .unwrap();
    let create = |id: &str| Operation::Create {
        request_id: id.into(),
        request: CreateRequest::persistent(vec![]),
    };
    let before = rows(&store);
    assert_eq!(
        store.execute(&key.id, &create("early")).unwrap_err().code,
        "authority-unavailable"
    );
    assert_eq!(rows(&store), before);

    // The same request succeeds once the owner is bound, and only there.
    let store = store.owned_for_test().unwrap();
    let Outcome::Conversation(room) = store.execute(&key.id, &create("early")).unwrap() else {
        panic!()
    };
    store
        .execute(
            &key.id,
            &Operation::Send {
                request_id: "send".into(),
                conversation_id: room.id.clone(),
                message: MessageDraft::text_all("journaled"),
            },
        )
        .unwrap();
    let task = TaskRequest::new(TaskCommand::Create {
        request_id: "task".into(),
        definition: TaskDefinition {
            conversation_id: room.id,
            scope: TaskScope {
                sms_enrollments: Vec::new(),
                operations: vec![TaskPermission::Send],
                recipients: vec![one.clone()],
            },
            expires_at: crate::now() + 300,
            initiating_event_id: None,
        },
    });
    store.execute_task(&key.id, &task).unwrap();
    assert_eq!(rows(&store), before, "an owner writes only the journal");
}
