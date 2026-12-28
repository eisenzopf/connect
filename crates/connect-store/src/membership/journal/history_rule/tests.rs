use super::*;
use crate::{append_budget::measure, Scope, Store};
use connect_protocol::{
    conversations::CreateRequest,
    messages::{MessageAudience, MessageDraft},
    Operation, Outcome,
};

#[test]
fn history_needs_current_scope_revision_and_correlated_committed_effect() {
    for (intent, prior) in [
        (Intent::Grant, Status::Absent),
        (Intent::Revoke, Status::Active),
    ] {
        assert!(select(intent, prior, 7, 7, false, true).is_err());
        assert!(select(intent, prior, 7, 7, true, false).is_err());
        assert!(select(intent, prior, 7, 8, true, true).is_err());
        assert!(select(intent, Status::Revoked, 7, 7, true, true).is_err());
        let selected = select(intent, prior, 7, 7, true, true).unwrap();
        assert!(applied(selected, intent, false, 17).is_err());
        assert!(applied(selected, intent, true, 0).is_err());
        applied(selected, intent, true, 17).unwrap();
    }
    assert!(select(Intent::Revoke, Status::Absent, 7, 7, true, true).is_err());
    assert!(select(Intent::Grant, Status::Active, 7, 7, true, true).is_err());
}

#[test]
fn exact_grant_and_revoke_recover_and_retry_without_a_second_append() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("share.sqlite3"), Default::default())
            .unwrap();
    let identity = |alias| {
        let who = store.create_identity(alias).unwrap().id;
        let key = store
            .issue(
                &who,
                Scope::collaboration(vec!["*".into()]),
                crate::now() + 600,
            )
            .unwrap()
            .id;
        (who, key)
    };
    let (alice, key) = identity("alice");
    let (bob, peer) = identity("bob");
    let Outcome::Conversation(room) = store
        .execute(
            &key,
            &Operation::Create {
                request_id: "open".into(),
                request: CreateRequest::persistent(vec![bob.clone()]),
            },
        )
        .unwrap()
    else {
        panic!("room")
    };
    let snapshot = store.membership_snapshot(&key, &room.id).unwrap();
    let pid = |who: &str| {
        snapshot
            .participants
            .iter()
            .find(|p| p.identity_id == who)
            .unwrap()
            .participant_id
            .clone()
    };
    let Outcome::Accepted { message_id, .. } = store
        .execute(
            &key,
            &Operation::Send {
                request_id: "private".into(),
                conversation_id: room.id.clone(),
                message: MessageDraft::text(
                    MessageAudience::Participants(vec![pid(&alice)]),
                    "owner-only",
                ),
            },
        )
        .unwrap()
    else {
        panic!("message")
    };
    let source = ContentRef {
        kind: ContentKind::Message,
        id: message_id,
    };
    let visible = |store: &Store| store.authorize_content(&peer, &room.id, &source).is_ok();
    assert!(!visible(&store));
    let request = |id: &str, revision, change| MembershipRequest {
        operation_id: id.into(),
        conversation_id: room.id.clone(),
        expected_revision: revision,
        change,
    };
    let grant = request(
        "grant",
        snapshot.revision,
        MembershipAction::ShareHistory {
            resources: vec![source.clone()],
            participants: vec![pid(&bob)],
            provenance: "One message".into(),
        },
    );
    let apply = |store: &Store, r: &MembershipRequest, cost| {
        measure(store, &r.operation_id, cost, || {
            store.execute_membership(&key, r.clone())
        })
    };
    let response = apply(&store, &grant, (1, 1)).unwrap();
    let MembershipOutcome::Sharing {
        sharing_id,
        revision,
        active: true,
        ..
    } = response.clone()
    else {
        panic!("grant")
    };
    assert!(visible(&store));
    let store = store.reopened_for_test();
    assert_eq!(apply(&store, &grant, (0, 0)).unwrap(), response);
    assert!(visible(&store));
    let revoke = request(
        "revoke",
        revision,
        MembershipAction::RevokeHistoryShare { sharing_id },
    );
    let withdrawn = apply(&store, &revoke, (1, 1)).unwrap();
    assert!(!visible(&store));
    let store = store.reopened_for_test();
    assert!(!visible(&store));
    assert_eq!(apply(&store, &revoke, (0, 0)).unwrap(), withdrawn);
    let repeat = request("repeat-revoke", revision + 1, revoke.change.clone());
    // Already revoked: refused each time, with nothing appended.
    assert_eq!(apply(&store, &repeat, (0, 0)).unwrap_err().code, "conflict");
    assert_eq!(apply(&store, &repeat, (0, 0)).unwrap_err().code, "conflict");
    assert_eq!(
        store.membership_snapshot(&key, &room.id).unwrap().revision,
        revision + 1
    );
    assert!(!visible(&store));
}
