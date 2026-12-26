//! Provider observations use the same immutable message construction boundary.
use super::*;
use crate::{AuthorityMode, AuthorityScope, Scope};
use connect_protocol::{conversations::CreateRequest, Limits, Operation, Outcome};

struct Fixture {
    _directory: tempfile::TempDir,
    store: Store,
    human: String,
    agent: String,
    third: String,
    conversation: String,
    session: String,
    _host: std::sync::Arc<Store>,
}
fn fixture() -> Fixture {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::initialize_owned_for_test(
        &directory.path().join("state.sqlite3"),
        Limits::default(),
    )
    .unwrap();
    let human = store.create_identity("provider-metadata-human").unwrap().id;
    let agent = store.create_identity("provider-metadata-agent").unwrap().id;
    let third = store.create_identity("provider-metadata-third").unwrap().id;
    let expiry = crate::now() + 600;
    let key = store
        .issue(
            &human,
            Scope::communications(vec![agent.clone(), third.clone()]),
            expiry,
        )
        .unwrap();
    let agent_key = store
        .issue(
            &agent,
            Scope::communications(vec![human.clone(), third.clone()]),
            expiry,
        )
        .unwrap();
    let Outcome::Conversation(room) = store
        .execute(
            &key.id,
            &Operation::Create {
                request_id: "provider-metadata-room".into(),
                request: CreateRequest::persistent(vec![agent.clone(), third.clone()]),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    store.load_runtime_memberships().unwrap();
    let host = store.task_media_host_for_test();
    let Outcome::Session(session) = store
        .execute(
            &key.id,
            &Operation::SessionInvite {
                request_id: "provider-metadata-invite".into(),
                conversation_id: room.id.clone(),
                participant_id: agent.clone(),
                media: vec!["audio".into()],
            },
        )
        .unwrap()
    else {
        panic!()
    };
    store
        .execute(
            &agent_key.id,
            &Operation::SessionAccept {
                request_id: "provider-metadata-accept".into(),
                conversation_id: room.id.clone(),
                session_id: session.id.clone(),
            },
        )
        .unwrap();
    Fixture {
        _directory: directory,
        store,
        human,
        agent,
        third,
        conversation: room.id,
        session: session.id,
        _host: host,
    }
}
fn old_rows(c: &rusqlite::Connection) -> i64 {
    c.query_row(
        "SELECT (SELECT COUNT(*) FROM messages)+(SELECT COUNT(*) FROM message_audiences)",
        [],
        |r| r.get(0),
    )
    .unwrap()
}
fn metadata(f: &Fixture, id: &str, sender: &str) {
    let c = f.store.connection().unwrap();
    let expected = crate::audience::member(&c, sender, &f.conversation, true).unwrap();
    // The journal owns this fact; the retired tables hold nothing.
    let (_, message) = crate::messages::journal::lookup(&c, &f.conversation, id)
        .unwrap()
        .unwrap();
    assert_eq!(
        message.sender_participant_id.as_ref(),
        Some(&expected.participant_id)
    );
    assert!(message.accepted_at.is_some());
    assert_eq!(old_rows(&c), 0);
}
#[test]
fn direct_transcript_fills_immutable_metadata_without_a_conversation_writer() {
    let f = fixture();
    let read = f
        .store
        .try_acquire_authority(&[AuthorityScope::conversation(
            &f.conversation,
            AuthorityMode::Read,
        )
        .unwrap()])
        .unwrap();
    let before = f.store.authority.test_admission_attempts();
    let message = f
        .store
        .record_session_transcript(
            &f.session,
            "metadata-user",
            "user",
            "final",
            "synthetic final transcript",
        )
        .unwrap()
        .unwrap();
    metadata(&f, &message.id, &f.human);
    assert_eq!(
        f.store
            .record_session_transcript(
                &f.session,
                "metadata-user",
                "user",
                "final",
                "synthetic final transcript"
            )
            .unwrap()
            .unwrap()
            .id,
        message.id
    );
    assert_eq!(f.store.authority.test_admission_attempts(), before);
    assert!(
        read.covers(&[AuthorityScope::conversation(&f.conversation, AuthorityMode::Read).unwrap()])
    );
}
#[test]
fn provider_report_corrections_and_gaps_keep_source_metadata_and_original_identity() {
    let f = fixture();
    let report = json!({"endedReason":"synthetic-end","summary":"first"});
    let original = f
        .store
        .record_session_outcome(&f.session, "metadata-report", &report)
        .unwrap();
    assert_eq!(
        f.store
            .record_session_outcome(&f.session, "metadata-report", &report)
            .unwrap()
            .id,
        original.id
    );
    let changed = json!({"endedReason":"synthetic-end","summary":"corrected"});
    let correction = f
        .store
        .record_session_outcome(&f.session, "metadata-report", &changed)
        .unwrap();
    assert_ne!(correction.id, original.id);
    assert_eq!(
        f.store
            .record_session_outcome(&f.session, "metadata-report", &changed)
            .unwrap()
            .id,
        correction.id
    );
    let gap = f
        .store
        .record_session_context_gap(&f.session, "metadata-gap", "end_report")
        .unwrap();
    let stored = original.body.len() + correction.body.len() + gap.body.len();
    assert_eq!(f.store.audit_message_bytes(), (0, stored as u64));
    for id in [&original.id, &correction.id, &gap.id] {
        metadata(&f, id, &f.agent);
    }
    let c = f.store.connection().unwrap();
    assert_eq!(
        crate::messages::get(&c, &f.conversation, &original.id)
            .unwrap()
            .body,
        original.body
    );
    assert_eq!(old_rows(&c), 0);
}
#[test]
fn provider_observation_keeps_exact_session_audience_despite_third_current_member() {
    let f = fixture();
    let message = f
        .store
        .record_session_transcript(
            &f.session,
            "metadata-assistant",
            "assistant",
            "final",
            "synthetic provider observation",
        )
        .unwrap()
        .unwrap();
    metadata(&f, &message.id, &f.agent);
    let c = f.store.connection().unwrap();
    let third = crate::audience::member(&c, &f.third, &f.conversation, true).unwrap();
    assert_eq!(message.audience.len(), 2);
    assert!(message
        .audience
        .iter()
        .all(|m| m.participant_id != third.participant_id));
}

#[test]
fn a_restart_replays_the_same_report_and_never_widens_it() {
    let f = fixture();
    let first = f
        .store
        .record_session_transcript(&f.session, "leg", "user", "final", "spoken once")
        .unwrap()
        .unwrap();
    let path = f.store.path().to_owned();
    let (directory, conversation) = (f._directory, f.conversation);
    drop((f._host, f.store));
    let store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let c = store.connection().unwrap();
    let (_, replayed) = crate::messages::journal::lookup(&c, &conversation, &first.id)
        .unwrap()
        .unwrap();
    assert_eq!(replayed, first);
    assert_eq!(old_rows(&c), 0);
    drop(directory);
}
