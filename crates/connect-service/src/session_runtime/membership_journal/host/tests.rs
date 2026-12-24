//! What people in a call are told when the member list cannot be published.
#![allow(clippy::unwrap_used)]
use super::*;
use crate::session_runtime::durable_open::TestStore;
use connect_protocol::membership::{MembershipAction, MembershipRequest};
use connect_protocol::provisioning::IdentityKind;
use connect_protocol::session_control::{Action, Request};
use std::time::Duration;

struct Call {
    world: TestStore,
    service: Arc<crate::Service>,
    _directory: tempfile::TempDir,
}

impl Call {
    async fn open() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let world = TestStore::create(&directory.path().join("call.sqlite"));
        let service = crate::Service::new(world.store.clone());
        service.install_canonical_runtime().unwrap();
        service.activate_session_journal().await.unwrap();
        let cid = world.conversation.clone();
        let room = world.store.runtime_session_directory(&cid).unwrap();
        let guest = room
            .members
            .iter()
            .find(|row| row.member.identity_id != world.owner)
            .unwrap();
        let invite = Request {
            operation_id: "invite".into(),
            conversation_id: cid,
            session_id: "call".into(),
            by_participant: None,
            expected_revision: None,
            action: Action::Invite {
                participants: vec![guest.member.participant_id.clone()],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: serde_json::json!({"audio":["opus"]}),
            },
        };
        service
            .runtime_session_command(world.key.clone(), invite, None, None, || true)
            .await
            .unwrap();
        let call = Self {
            world,
            service,
            _directory: directory,
        };
        assert_eq!(call.read(), "ok");
        call
    }

    fn server(&self) -> &Arc<Server> {
        self.service.canonical_runtime.get().unwrap()
    }

    fn room(&self) -> Room {
        let writer = self.server().membership_writer().unwrap();
        writer.host.room(&self.world.conversation).unwrap()
    }

    /// The answer a person in the call gets now.
    fn read(&self) -> String {
        let (store, cid) = (&self.world.store, &self.world.conversation);
        match store.session_view(&self.world.key, cid, "call") {
            Ok(_) => "ok".into(),
            Err(error) => error.code,
        }
    }

    async fn reads(&self, expected: &str) {
        let arrived = async {
            while self.read() != expected {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let limit = tokio::time::timeout(Duration::from_secs(10), arrived);
        assert!(limit.await.is_ok(), "{} is not {expected}", self.read());
    }

    /// Someone else joins the conversation, but not the call.
    async fn add(&self, name: &str) {
        let (store, cid) = (&self.world.store, &self.world.conversation);
        let person = store.create_identity(&format!("later-{name}")).unwrap().id;
        let end = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let revision = store.membership_snapshot(&self.world.key, cid);
            let added = revision.and_then(|room| {
                store.execute_membership(
                    &self.world.key,
                    MembershipRequest {
                        operation_id: format!("add-{name}"),
                        conversation_id: cid.clone(),
                        expected_revision: room.revision,
                        change: MembershipAction::Add {
                            identity_id: person.clone(),
                            kind: IdentityKind::Human,
                            role: "participant".into(),
                        },
                    },
                )
            });
            match added {
                Err(e) if e.code == "authority-busy" && std::time::Instant::now() < end => {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                answer => return drop(answer.unwrap()),
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn later_changes_after_a_failed_publication_do_not_make_people_wait_again() {
    let call = Call::open().await;
    call.add("first").await;
    call.reads("ok").await;
    // An uncertain save makes the owner unable to publish from now on.
    let room = call.room();
    let active = room.lock().await;
    let directory = active.as_ref().unwrap().directory.clone();
    drop(active);
    directory
        .propagation_failed
        .store(true, MemoryOrder::Release);
    call.add("second").await;
    call.reads("forbidden").await;
    // Someone leaves or loses a connection: a save that began before the change.
    let writer = call.server().membership_writer().unwrap();
    let calls = writer.directory_sessions(&directory).unwrap();
    assert_eq!(calls.len(), 1);
    for later in ["third", "fourth"] {
        for (_, session_k) in &calls {
            let saved = writer.host.publish(&writer.views, &directory, *session_k);
            saved.unwrap();
        }
        assert_eq!(call.read(), "forbidden");
        call.add(later).await;
        assert_eq!(call.read(), "forbidden");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(call.read(), "forbidden");
    }
    call.service.drain_canonical_runtime().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_owner_that_was_replaced_refuses_nobody() {
    let call = Call::open().await;
    let room = call.room();
    let first = room.lock().await.as_ref().unwrap().provision.clone();
    call.add("first").await;
    call.reads("ok").await;
    // The newer owner is held back, so its people can only be told to wait.
    let held = room.lock().await;
    assert_ne!(
        held.as_ref().unwrap().provision.generation,
        first.generation
    );
    call.add("second").await;
    assert_eq!(call.read(), "authority-busy");
    drop(held);
    call.reads("ok").await;
    call.server().abandon_membership(&first).await.unwrap();
    let held = room.lock().await;
    call.add("third").await;
    assert_eq!(call.read(), "authority-busy");
    drop(held);
    call.reads("ok").await;
    call.service.drain_canonical_runtime().await.unwrap();
}
