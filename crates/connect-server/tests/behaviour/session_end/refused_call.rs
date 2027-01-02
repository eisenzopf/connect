//! A new call that is refused leaves the call that is running alone.
#![allow(clippy::unwrap_used)]
use connect_client::{
    canonical::CanonicalHttpClient,
    conversations::{CloseOptions, CreateRequest},
    session_control::{Action, Request},
};
use std::time::Duration;

#[path = "../replace_harness.rs"]
pub(super) mod replace_harness;
pub(super) use replace_harness::*;

pub(super) fn command(
    cid: &str,
    call: &str,
    name: &str,
    revision: Option<u64>,
    action: Action,
) -> Request {
    Request {
        operation_id: format!("{call}-{name}"),
        conversation_id: cid.into(),
        session_id: call.into(),
        by_participant: None,
        expected_revision: revision,
        action,
    }
}

fn audio() -> serde_json::Value {
    serde_json::json!({"audio":["g.711-mu"]})
}

fn ring(cid: &str, call: &str, callee: &str) -> Request {
    let invite = Action::Invite {
        participants: vec![callee.into()],
        medium: "voice".into(),
        intent: "conference".into(),
        capabilities: audio(),
    };
    command(cid, call, "ring", None, invite)
}

pub(super) fn over() -> Action {
    Action::End {
        reason_code: 200,
        reason: "over".into(),
    }
}

pub(super) async fn open(host: &Host, identity: &str, rights: &[&str]) -> CanonicalHttpClient {
    let key = host.issue(identity, rights);
    let config = host.http_config(&key.token);
    CanonicalHttpClient::open(config).await.unwrap()
}

/// Add `who` to the conversation, or remove them if they are in it.
pub(super) async fn change(owner: &mut CanonicalHttpClient, cid: &str, name: &str, who: &str) {
    for attempt in 0..100 {
        let rooms = owner.list_conversations(Default::default()).await.unwrap();
        let room = rooms.conversations.iter().find(|r| r.id == cid).unwrap();
        let change = match room.participants.iter().find(|p| p.identity_id == who) {
            None => serde_json::json!({"type":"conversation.participant.add",
                "payload":{"identity_id":who,"kind":"human","role":"observer"}}),
            Some(person) => serde_json::json!({"type":"conversation.participant.remove",
                "payload":{"participant_id":person.participant_id,"reason":"done"}}),
        };
        let change = serde_json::from_value(change).unwrap();
        let done = owner
            .participant_change(cid, name, Some(room.revision), change)
            .await;
        match done {
            Ok(_) => return,
            Err(e) if attempt < 99 && format!("{e:?}").contains("busy") => {}
            Err(e) => panic!("{name}: {e:?}"),
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

pub(super) const MANAGE: [&str; 3] = [
    "conversation.participant.add",
    "conversation.participant.remove",
    "conversation.close",
];

/// The second call is refused, because the server has no room for it or
/// because it cannot be saved. Then somebody is added to the conversation and
/// removed again. The two people in the first call go on hearing each other.
/// The refused call is taken when nothing stands in its way any more. A
/// conversation with a refused call can be closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_call_does_not_take_the_sound_of_the_running_one() {
    for no_room in [true, false] {
        let mut host = Host::start("EdDSA").await;
        if no_room {
            host.config.limits.sessions = 1;
            host.restart().await;
        }
        let mut call = establish_call(&host).await;
        let cid = call.cid.clone();
        assert!(hears(&mut call.old, &mut call.remote).await);
        assert!(hears(&mut call.remote, &mut call.old).await);

        let mut owner = open(&host, &host.owner.identity_id, &MANAGE).await;
        let second = ring(&cid, "second", &call.remote_participant);
        let raw = rusqlite::Connection::open(&host.config.database).unwrap();
        let unsaved = |refuse: bool| {
            if !no_room {
                raw.execute_batch(if refuse {
                    "CREATE TRIGGER refuse_call BEFORE INSERT ON durable_journal_facts
                     WHEN NEW.subject_kind=7 BEGIN SELECT RAISE(ABORT,'refused'); END;"
                } else {
                    "DROP TRIGGER refuse_call"
                })
                .unwrap();
            }
        };
        unsaved(true);
        let refused = owner.session_command(second.clone()).await.unwrap_err();
        assert_eq!(format!("{refused:?}").contains("capacity"), no_room);
        unsaved(false);

        let name = format!("newcomer-{no_room}");
        let newcomer = host.server().store.create_identity(&name).unwrap().id;
        for step in ["added", "removed"] {
            change(&mut owner, &cid, step, &newcomer).await;
            tokio::time::sleep(Duration::from_millis(300)).await;
            let there = hears(&mut call.old, &mut call.remote).await;
            let back = hears(&mut call.remote, &mut call.old).await;
            assert!(there && back, "no room {no_room}, {step}: {there} {back}");
        }

        if no_room {
            for n in 0..30 {
                let another = ring(&cid, &format!("another-{n}"), &call.remote_participant);
                let refused = owner.session_command(another).await.unwrap_err();
                assert!(format!("{refused:?}").contains("capacity"), "{refused:?}");
            }
            let revision = topology_revision(&call.remote_config, &cid).await;
            let end = command(&cid, SESSION, "over", Some(revision), over());
            owner.session_command(end).await.unwrap();
        }
        // The same call again, under the same name.
        owner.session_command(second).await.unwrap();

        if !no_room {
            change(&mut owner, &cid, "out", &host.peer.identity_id).await;
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert!(!hears(&mut call.old, &mut call.remote).await);
            assert!(!hears(&mut call.remote, &mut call.old).await);
            change(&mut owner, &cid, "newcomer-back", &newcomer).await;
        }

        // A conversation whose only call was refused can be closed.
        let guest = vec![host.peer.identity_id.clone()];
        let mut other = CreateRequest::persistent(guest);
        other.tenant_id = Some(TENANT.into());
        let other = owner.create_conversation("other", other).await.unwrap();
        let mut people = other.participants.iter();
        let guest = people.find(|p| p.identity_id == host.peer.identity_id);
        let third = ring(&other.id, "third", &guest.unwrap().participant_id);
        unsaved(true);
        let refused = owner.session_command(third).await.unwrap_err();
        assert_eq!(format!("{refused:?}").contains("capacity"), no_room);
        unsaved(false);
        let options = CloseOptions {
            expected_revision: Some(other.revision),
            reason_code: None,
            reason: None,
        };
        let closed = owner.close_conversation("close", &other.id, options).await;
        assert!(closed.unwrap().closed);
        drop(call);
        host.finish().await;
    }
}

/// Only a call without any saved state is passed over. When the new list of
/// the running call itself is lost once, the next try publishes it, and the
/// two people in it hear each other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_call_whose_list_is_lost_once_gets_it_at_the_next_try() {
    let mut host = Host::start("EdDSA").await;
    host.config.limits.sessions = 1;
    host.restart().await;
    let mut call = establish_call(&host).await;
    let cid = call.cid.clone();
    let mut owner = open(&host, &host.owner.identity_id, &MANAGE).await;
    let second = ring(&cid, "second", &call.remote_participant);
    assert!(owner.session_command(second).await.is_err());

    let store = host.server().store.clone();
    let newcomer = store.create_identity("newcomer").unwrap().id;
    store.lose_next_runtime_roster_for_test();
    change(&mut owner, &cid, "added", &newcomer).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(hears(&mut call.old, &mut call.remote).await);
    assert!(hears(&mut call.remote, &mut call.old).await);
    drop(call);
    host.finish().await;
}

/// The list is lost at the very change that removes one of the two people.
/// The removal is saved. Neither hears the other any more, and the removed
/// person can read nothing. The conversation stays closed to everybody until
/// the next start, which goes by what was saved: the others are back, and
/// the removed person is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_list_lost_at_a_removal_does_not_bring_the_removed_person_back() {
    let mut host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let cid = call.cid.clone();
    let mut owner = open(&host, &host.owner.identity_id, &MANAGE).await;
    let mut peer = open(&host, &host.peer.identity_id, &[]).await;
    assert!(peer.conversation_snapshot(&cid, page()).await.is_ok());
    assert!(hears(&mut call.old, &mut call.remote).await);
    assert!(hears(&mut call.remote, &mut call.old).await);

    let store = host.server().store.clone();
    store.lose_next_runtime_roster_for_test();
    change(&mut owner, &cid, "out", &host.peer.identity_id).await;
    for _ in 0..2 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!hears(&mut call.old, &mut call.remote).await);
        assert!(!hears(&mut call.remote, &mut call.old).await);
        let read = peer.conversation_snapshot(&cid, page()).await;
        println!("removed person: {:?}", read.unwrap_err());
        let read = owner.conversation_snapshot(&cid, page()).await;
        let refused = format!("{:?}", read.unwrap_err());
        assert!(refused.contains("authority-busy"), "{refused}");
    }
    // This can be armed again only after the first loss really happened.
    store.lose_next_runtime_roster_for_test();
    drop((call, owner, peer, store));

    host.restart().await;
    let mut owner = open(&host, &host.owner.identity_id, &MANAGE).await;
    let mut peer = open(&host, &host.peer.identity_id, &[]).await;
    assert!(owner.conversation_snapshot(&cid, page()).await.is_ok());
    let read = peer.conversation_snapshot(&cid, page()).await;
    let refused = format!("{:?}", read.unwrap_err());
    assert!(refused.contains("forbidden"), "{refused}");
    host.finish().await;
}

fn page() -> rvoip_uctp::v2::payloads::ConversationGet {
    serde_json::from_value(serde_json::json!({"limit":100})).unwrap()
}

/// A call that is being saved while the members change is there afterwards and
/// can be answered, or it was refused and the same call can be made again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_made_while_the_members_change_is_never_half_there() {
    let host = Host::start("EdDSA").await;
    let call = establish_call(&host).await;
    let cid = call.cid.clone();
    let mut owner = open(&host, &host.owner.identity_id, &MANAGE).await;
    let mut caller = open(&host, &host.owner.identity_id, &[]).await;
    let mut peer = open(&host, &host.peer.identity_id, &[]).await;
    let newcomer = host.server().store.create_identity("newcomer").unwrap().id;
    let mut again = 0;
    for n in 0..40 {
        let name = format!("call-{n}");
        let invite = ring(&cid, &name, &call.remote_participant);
        let change_name = format!("change-{n}");
        let (mut told, ()) = tokio::join!(
            async {
                tokio::time::sleep(Duration::from_millis(n % 20)).await;
                caller.session_command(invite.clone()).await
            },
            change(&mut owner, &cid, &change_name, &newcomer)
        );
        for _ in 0..50 {
            if told.is_ok() {
                break;
            }
            again += 1;
            tokio::time::sleep(Duration::from_millis(20)).await;
            told = caller.session_command(invite.clone()).await;
        }
        assert!(told.is_ok(), "{name}: {told:?}");
        let accept = Action::Accept {
            capabilities: audio(),
        };
        let accept = command(&cid, &name, "accept", Some(0), accept);
        peer.session_command(accept).await.unwrap();
        let end = command(&cid, &name, "over", Some(1), over());
        caller.session_command(end).await.unwrap();
    }
    println!("{again} repeats");
    drop(call);
    host.finish().await;
}
