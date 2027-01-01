//! What people in a call are told when the member list cannot be published.
#![allow(clippy::unwrap_used)]
use super::*;
use crate::session_runtime::durable_open::TestStore;
use connect_protocol::membership::{MembershipAction, MembershipRequest};
use connect_protocol::provisioning::IdentityKind;
use connect_protocol::session_control::{Action, Request};
use connect_protocol::transitions::OperationAction;
use std::time::Duration;

struct Call {
    world: TestStore,
    service: Arc<crate::Service>,
    invite: Request,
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
        let call = Self {
            world,
            service,
            invite,
            _directory: directory,
        };
        call.command().await;
        assert_eq!(call.read(), "ok");
        call
    }

    /// Sending it again returns the first answer.
    async fn command(&self) {
        let (key, invite) = (self.world.key.clone(), self.invite.clone());
        let sent = self
            .service
            .runtime_session_command(key, invite, None, None, || true);
        sent.await.unwrap();
    }

    async fn status(&self) {
        let (key, identity) = (&self.world.key, &self.world.owner);
        let operation_id = self.invite.operation_id.clone();
        let query = connect_store::PeerOperationClaim {
            action: OperationAction::Get { operation_id },
            conversation_id: None,
            session_id: None,
            connection_id: None,
        };
        let found = self
            .service
            .runtime_session_status(key, identity, &query, None);
        assert!(found.await.unwrap().is_some());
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_command_or_its_status_publishes_the_list_while_the_renewal_is_slow() {
    let call = Call::open().await;
    let writer = call.server().membership_writer().unwrap();
    let slow = writer.host.renewal.lock().await;
    for (name, by_command) in [("first", true), ("second", false)] {
        call.add(name).await;
        assert_eq!(call.read(), "authority-busy");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(call.read(), "authority-busy");
        if by_command {
            call.command().await;
        } else {
            call.status().await;
        }
        assert_eq!(call.read(), "ok");
    }
    drop(slow);
    call.add("third").await;
    call.reads("ok").await;
    call.service.drain_canonical_runtime().await.unwrap();
}

/// Where a waiting read ends: it looks again after each notice.
async fn settled(host: &Host, cid: &str) -> ReadState {
    loop {
        let state = host.read_settles(cid).await;
        if !matches!(state, ReadState::Changing) {
            return state;
        }
    }
}

/// A reader that waits must hear of the renewal although its owner holds
/// nothing of the room while it loads the new list, and must not be told
/// that nobody is coming.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_waits_while_the_renewal_loads_the_list_and_hears_of_its_end() {
    let call = Call::open().await;
    let cid = call.world.conversation.clone();
    let host = &call.server().membership_writer().unwrap().host;
    assert!(matches!(host.read_state(&cid), ReadState::Ready));
    let slow = host.renewal.lock().await;
    call.add("first").await;
    assert!(!call.room().tally().held(), "nobody holds the room");
    assert!(matches!(host.read_state(&cid), ReadState::Changing));
    let mut settles = std::pin::pin!(settled(host, &cid));
    let early = tokio::time::timeout(Duration::from_millis(100), &mut settles).await;
    assert!(early.is_err(), "told before the list was there");
    drop(slow);
    let state = tokio::time::timeout(Duration::from_secs(10), settles).await;
    assert!(matches!(state, Ok(ReadState::Ready)));

    // An owner that gives up ends the wait, and nobody waits after that.
    let slow = host.renewal.lock().await;
    let last = call.room().lock().await.as_ref().unwrap().provision.clone();
    call.add("second").await;
    let mut settles = std::pin::pin!(settled(host, &cid));
    let early = tokio::time::timeout(Duration::from_millis(100), &mut settles).await;
    assert!(early.is_err(), "told before the owner gave up");
    call.server().abandon_membership(&last).await.unwrap();
    let state = tokio::time::timeout(Duration::from_secs(10), settles).await;
    assert!(matches!(state, Ok(ReadState::Unready)));
    drop(slow);
    call.service.drain_canonical_runtime().await.unwrap();
}
