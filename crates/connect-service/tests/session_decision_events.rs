//! What the two members of an invitation read after it is decided.
#![allow(clippy::unwrap_used)]
use connect_protocol::{events::EventQuery, Limits, Operation, Outcome};
use connect_store::{Scope, Store};
use std::sync::Arc;

#[path = "support/session_host.rs"]
mod session_host;

struct Fixture {
    host: session_host::SessionHost,
    dir: tempfile::TempDir,
    store: Arc<Store>,
    inviter: String,
    invitee: String,
    conversation: String,
    session: String,
    // Each member's reader credential and where its event read begins.
    readers: [(String, String); 2],
}
fn after(cursor: Option<String>) -> EventQuery {
    EventQuery {
        after: cursor,
        limit: Some(100),
        lease: None,
        lease_seconds: None,
        wait_ms: 0,
    }
}
fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Arc::new(Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap());
    let host = session_host::SessionHost::start(&store);
    let a = store.create_identity("alice").unwrap().id;
    let b = store.create_identity("bob").unwrap().id;
    let expiry = chrono::Utc::now().timestamp() + 600;
    let inviter = store
        .issue(&a, Scope::communications(vec![b.clone()]), expiry)
        .unwrap()
        .id;
    let invitee = store
        .issue(&b, Scope::communications(vec![a.clone()]), expiry)
        .unwrap()
        .id;
    let Outcome::Conversation(c) = store
        .execute(
            &inviter,
            &Operation::Create {
                request_id: "create".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(
                    vec![b.clone()],
                ),
            },
        )
        .unwrap()
    else {
        panic!("conversation")
    };
    // A first read returns the state and a cursor. What follows the cursor
    // are the events from here on, which is before the Session exists.
    let readers = [(&a, &b), (&b, &a)].map(|(member, peer)| {
        let reader = store
            .issue(member, Scope::collaboration(vec![peer.clone()]), expiry)
            .unwrap()
            .id;
        let first = store
            .conversation_events(&reader, &c.id, after(None))
            .unwrap();
        (reader, first.cursor)
    });
    let Outcome::Session(s) = store
        .execute(
            &inviter,
            &Operation::SessionInvite {
                request_id: "invite".into(),
                conversation_id: c.id.clone(),
                participant_id: b,
                media: vec!["audio".into()],
            },
        )
        .unwrap()
    else {
        panic!("session")
    };
    Fixture {
        host,
        dir,
        store,
        inviter,
        invitee,
        conversation: c.id,
        session: s.id,
        readers,
    }
}
/// The states of this Session that one member's events carry, in order.
fn states(
    store: &Store,
    f_conversation: &str,
    session: &str,
    reader: &(String, String),
) -> Vec<String> {
    let page = store
        .conversation_events(&reader.0, f_conversation, after(Some(reader.1.clone())))
        .unwrap();
    assert!(!page.has_more);
    page.events
        .iter()
        .filter(|event| event.session_id.as_deref() == Some(session))
        .map(|event| {
            let body = serde_json::to_value(&event.data).unwrap();
            match body["kind"].as_str().unwrap() {
                "session_control" => body["data"]["state"].as_str().unwrap().to_owned(),
                _ => body["data"]["session"]["state"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            }
        })
        .collect()
}
fn each_member_reads(decision: Operation, by_invitee: bool, state: &str) {
    let f = fixture();
    let key = if by_invitee { &f.invitee } else { &f.inviter };
    f.store.execute(key, &decision_for(&f, decision)).unwrap();
    let expected = vec!["invited".to_owned(), state.to_owned()];
    for reader in &f.readers {
        assert_eq!(
            states(&f.store, &f.conversation, &f.session, reader),
            expected
        );
    }
    // The same is read from the saved facts after a restart.
    let Fixture {
        host,
        dir,
        store,
        conversation,
        session,
        readers,
        ..
    } = f;
    drop(host);
    drop(store);
    let restarted =
        Arc::new(Store::open(&dir.path().join("state.sqlite3"), Limits::default()).unwrap());
    let _host = session_host::SessionHost::start(&restarted);
    for reader in &readers {
        assert_eq!(
            states(&restarted, &conversation, &session, reader),
            expected
        );
    }
}
fn decision_for(f: &Fixture, decision: Operation) -> Operation {
    match decision {
        Operation::SessionReject { .. } => Operation::SessionReject {
            request_id: "reject".into(),
            conversation_id: f.conversation.clone(),
            session_id: f.session.clone(),
            reason: Some("declined".into()),
        },
        _ => Operation::SessionCancel {
            request_id: "cancel".into(),
            conversation_id: f.conversation.clone(),
            session_id: f.session.clone(),
        },
    }
}

#[test]
fn a_rejected_invitation_is_read_once_by_the_inviter_and_the_invitee() {
    each_member_reads(
        Operation::SessionReject {
            request_id: String::new(),
            conversation_id: String::new(),
            session_id: String::new(),
            reason: None,
        },
        true,
        "rejected",
    );
}

#[test]
fn a_cancelled_invitation_is_read_once_by_the_inviter_and_the_invitee() {
    each_member_reads(
        Operation::SessionCancel {
            request_id: String::new(),
            conversation_id: String::new(),
            session_id: String::new(),
        },
        false,
        "cancelled",
    );
}
