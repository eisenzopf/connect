//! A conversation can be closed after its members changed.
use super::refused_call::{change, command, open, over, replace_harness::*, MANAGE};
use connect_client::conversations::CloseOptions;

/// Somebody was added while a call was going on, and was removed again. The
/// conversation is closed at the revision that everybody is told, and a close
/// at the revision of before is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conversation_closes_after_its_members_changed() {
    for with_a_call in [true, false] {
        let host = Host::start("EdDSA").await;
        let call = establish_call(&host).await;
        let cid = call.cid.clone();
        let mut owner = open(&host, &host.owner.identity_id, &MANAGE).await;
        if !with_a_call {
            let revision = topology_revision(&call.remote_config, &cid).await;
            let end = command(&cid, SESSION, "over", Some(revision), over());
            owner.session_command(end).await.unwrap();
        }
        let newcomer = host.server().store.create_identity("newcomer").unwrap().id;
        let mut revisions = Vec::new();
        for step in ["added", "removed"] {
            change(&mut owner, &cid, step, &newcomer).await;
            let rooms = owner.list_conversations(Default::default()).await.unwrap();
            let room = rooms.conversations.iter().find(|r| r.id == cid).unwrap();
            revisions.push(room.revision);
        }
        for (name, revision, closes) in [
            ("too-old", revisions[0], false),
            ("close-it", revisions[1], true),
        ] {
            let options = CloseOptions {
                expected_revision: Some(revision),
                reason_code: None,
                reason: None,
            };
            let told = owner.close_conversation(name, &cid, options).await;
            let what = format!("a call {with_a_call}, {name}: {told:?}");
            assert_eq!(told.is_ok_and(|room| room.closed), closes, "{what}");
        }
        drop(call);
        host.finish().await;
    }
}
