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
        Self::on(directory, world).await
    }

    async fn on(directory: tempfile::TempDir, world: TestStore) -> Self {
        let service = crate::Service::new(world.store.clone());
        service.install_canonical_runtime().unwrap();
        service.activate_session_journal().await.unwrap();
        let invite = Self::invitation(&world, &world.conversation, "call");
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

    fn invitation(world: &TestStore, cid: &str, session: &str) -> Request {
        let room = world.store.runtime_session_directory(cid).unwrap();
        let guest = room
            .members
            .iter()
            .find(|row| row.member.identity_id != world.owner)
            .unwrap();
        Request {
            operation_id: format!("invite-{session}"),
            conversation_id: cid.into(),
            session_id: session.into(),
            by_participant: None,
            expected_revision: None,
            action: Action::Invite {
                participants: vec![guest.member.participant_id.clone()],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: serde_json::json!({"audio":["opus"]}),
            },
        }
    }

    /// Sending it again returns the first answer.
    async fn command(&self) {
        self.send(self.invite.clone()).await;
    }

    async fn send(&self, invite: Request) {
        let key = self.world.key.clone();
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
        self.read_in(&self.world.conversation, "call")
    }

    fn read_in(&self, cid: &str, session: &str) -> String {
        match self.world.store.session_view(&self.world.key, cid, session) {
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
        self.add_to(&self.world.conversation, name).await;
    }

    async fn add_to(&self, cid: &str, name: &str) {
        let store = &self.world.store;
        let person = store.create_identity(&format!("later-{name}")).unwrap().id;
        let end = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let revision = store.membership_snapshot(&self.world.key, cid);
            let added = revision.and_then(|room| {
                store.execute_membership(
                    &self.world.key,
                    MembershipRequest {
                        operation_id: format!("add-{name}"),
                        conversation_id: cid.into(),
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

impl Call {
    fn host(&self) -> &Arc<Host> {
        &self.server().membership_writer().unwrap().host
    }

    /// The renewals from now on give up after a moment.
    fn impatient(&self) {
        *self.host().limit.lock().unwrap() = Some(Duration::from_millis(200));
    }

    fn attempts(&self) -> usize {
        self.host().owed.load(MemoryOrder::Acquire)
    }

    /// The attempts after the next event, once no more follow.
    async fn rested(&self) -> usize {
        let mut seen = self.attempts();
        loop {
            tokio::time::sleep(Duration::from_millis(400)).await;
            let now = self.attempts();
            if now == seen {
                return now;
            }
            assert!(now < 20, "the attempts bring each other");
            seen = now;
        }
    }
}

/// Nobody in a call that everybody left asks for its list again. A commit by
/// anybody does, each brings a bounded try, and the readers hear one refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_list_that_could_not_be_read_is_asked_for_again_at_the_next_commit() {
    let call = Call::open().await;
    call.impatient();
    call.host().unread.store(true, MemoryOrder::Release);
    call.add("first").await;
    call.reads("forbidden").await;
    let first = call.rested().await;
    assert!(first >= 1, "the list is still owed");
    call.world.store.create_identity("unrelated").unwrap();
    let second = call.rested().await;
    assert!(second > first, "a commit brings the next try");
    // A read lets a lock go, but that did not stand in the way.
    assert_eq!(call.read(), "forbidden");
    assert_eq!(
        call.rested().await,
        second,
        "without a commit nothing tries"
    );
    call.host().unread.store(false, MemoryOrder::Release);
    call.world.store.create_identity("another").unwrap();
    call.reads("ok").await;
    let done = call.rested().await;
    // The next change has one watcher again, and the old one is gone.
    call.add("second").await;
    call.reads("ok").await;
    assert_eq!(call.rested().await, done);
    call.service.drain_canonical_runtime().await.unwrap();
}

/// A call that was refused before it was saved has no list. It doesn't keep
/// the other calls from theirs when the next person comes. A saved call is never
/// passed over: when its list is lost once, the next try publishes it.
#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_that_was_never_saved_has_no_list_to_publish() {
    let call = Call::open().await;
    let raw = rusqlite::Connection::open(call._directory.path().join("call.sqlite")).unwrap();
    raw.execute_batch(
        "CREATE TRIGGER refuse_call BEFORE INSERT ON durable_journal_facts
         WHEN NEW.subject_kind=7 BEGIN SELECT RAISE(ABORT,'refused'); END;",
    )
    .unwrap();
    let never = Call::invitation(&call.world, &call.world.conversation, "never");
    let key = call.world.key.clone();
    let sent = call
        .service
        .runtime_session_command(key, never, None, None, || true);
    assert!(sent.await.is_err());
    raw.execute_batch("DROP TRIGGER refuse_call").unwrap();

    let list = async || call.room().lock().await.as_ref().unwrap().directory.clone();
    for (person, lost) in [("first", false), ("second", true)] {
        let before = list().await;
        if lost {
            call.world.store.lose_next_runtime_roster_for_test();
        }
        call.add(person).await;
        let end = std::time::Instant::now() + Duration::from_secs(10);
        while Arc::ptr_eq(&before, &list().await) {
            assert!(std::time::Instant::now() < end, "the new list never came");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        call.reads("ok").await;
    }
    call.service.drain_canonical_runtime().await.unwrap();
}

/// An attempt that withdrew somebody and then failed must not wake itself
/// over and over. The person stays out when the list is published at last.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_attempt_that_fails_after_its_withdrawal_rests() {
    let call = Call::open().await;
    let room = call
        .world
        .store
        .runtime_session_directory(&call.world.conversation);
    let guest = room
        .unwrap()
        .members
        .iter()
        .find(|row| row.member.identity_id != call.world.owner)
        .unwrap()
        .member
        .identity_id
        .clone();
    call.impatient();
    // The renewal itself cannot read, so the first attempt withdraws.
    call.host().unread.store(true, MemoryOrder::Release);
    call.host().unwatched.store(true, MemoryOrder::Release);
    use connect_protocol::provisioning::ProvisioningCommand;
    let revoke = ProvisioningCommand::RevokeIdentity {
        operation_id: "revoke-guest".into(),
        identity_id: guest.clone(),
        expected_revision: 0,
    };
    let (key, service) = (call.world.key.clone(), call.service.clone());
    service.execute_provisioning(key, revoke).await.unwrap();
    call.reads("forbidden").await;
    let before = call.rested().await;
    call.host().unread.store(false, MemoryOrder::Release);
    call.world.store.create_identity("unrelated").unwrap();
    let after = call.rested().await;
    println!("{} attempts for one commit", after - before);
    assert!((1..=2).contains(&(after - before)), "{before} to {after}");
    call.host().unwatched.store(false, MemoryOrder::Release);
    call.world.store.create_identity("another").unwrap();
    call.reads("ok").await;
    let active = call.room().lock().await.as_ref().unwrap().directory.clone();
    assert!(active.active_member(&guest).is_err());
    call.service.drain_canonical_runtime().await.unwrap();
}

/// Two calls of one server both owe their list. Each attempt reads the Store,
/// lets its locks go, and then fails. They must not wake each other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_calls_that_owe_their_lists_do_not_wake_each_other() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("call.sqlite"));
    let other = format!("conv_{}", uuid::Uuid::new_v4());
    let guest = world.store.create_identity("beside").unwrap().id;
    world
        .store
        .import_prior_room_for_test(&other, &world.owner, &guest);
    let call = Call::on(directory, world).await;
    call.send(Call::invitation(&call.world, &other, "beside"))
        .await;
    assert_eq!(call.read_in(&other, "beside"), "ok");
    call.impatient();
    // The renewals cannot read, so that both lists are owed.
    call.host().unread.store(true, MemoryOrder::Release);
    call.host().unwatched.store(true, MemoryOrder::Release);
    call.add("first").await;
    call.add_to(&other, "first-beside").await;
    call.reads("forbidden").await;
    let end = std::time::Instant::now() + Duration::from_secs(10);
    while call.read_in(&other, "beside") != "forbidden" {
        assert!(std::time::Instant::now() < end);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let before = call.rested().await;
    assert!(before >= 2, "both lists are owed");
    // From now on an attempt reads its list and fails after that.
    call.host().unread.store(false, MemoryOrder::Release);
    call.world.store.create_identity("unrelated").unwrap();
    let after = call.rested().await;
    println!("{} attempts of two calls for one commit", after - before);
    assert!((2..=4).contains(&(after - before)), "{before} to {after}");
    call.host().unwatched.store(false, MemoryOrder::Release);
    call.world.store.create_identity("another").unwrap();
    call.reads("ok").await;
    while call.read_in(&other, "beside") != "ok" {
        assert!(std::time::Instant::now() < end + Duration::from_secs(20));
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    call.service.drain_canonical_runtime().await.unwrap();
}

/// A server that stops does not wait for a list that it still owes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_that_stops_gives_up_an_owed_list_at_once() {
    let call = Call::open().await;
    call.impatient();
    call.host().unread.store(true, MemoryOrder::Release);
    call.add("first").await;
    call.reads("forbidden").await;
    call.rested().await;
    let began = std::time::Instant::now();
    call.service.drain_canonical_runtime().await.unwrap();
    assert!(
        began.elapsed() < Duration::from_secs(1),
        "{:?}",
        began.elapsed()
    );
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
