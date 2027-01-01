//! A conversation can be closed after its members changed.
use super::refused_call::{change, command, open, over, replace_harness::*, MANAGE};
use connect_client::{canonical::CanonicalHttpClient, conversations::CloseOptions};

/// Somebody was added, and in some rounds removed again, while a call is going
/// on or after it. A close at the revision of before the last change is
/// refused. One at the revision that everybody is told closes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conversation_closes_after_its_members_changed() {
    let both = &["added", "removed"][..];
    for (with_a_call, steps) in [(true, &both[..1]), (true, both), (false, both)] {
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
        let mut revisions = vec![revision(&mut owner, &cid).await];
        for step in steps {
            change(&mut owner, &cid, step, &newcomer).await;
            revisions.push(revision(&mut owner, &cid).await);
        }
        let now = revisions.pop().unwrap();
        for (name, at, closes) in [
            ("too-old", *revisions.last().unwrap(), false),
            ("close-it", now, true),
        ] {
            let options = CloseOptions {
                expected_revision: Some(at),
                reason_code: None,
                reason: None,
            };
            let told = owner.close_conversation(name, &cid, options).await;
            let what = format!("a call {with_a_call}, {steps:?}, {name}: {told:?}");
            assert!(closes || what.contains("\"conflict\""), "{what}");
            assert_eq!(told.is_ok_and(|room| room.closed), closes, "{what}");
        }
        drop(call);
        host.finish().await;
    }
}

async fn revision(owner: &mut CanonicalHttpClient, cid: &str) -> u64 {
    let rooms = owner.list_conversations(Default::default()).await.unwrap();
    let mut rooms = rooms.conversations.iter();
    rooms.find(|room| room.id == cid).unwrap().revision
}
