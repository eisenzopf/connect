//! Phones answer the invitation they rang for. Somebody else joining first
//! changes the Session revision, but does not answer that invitation.
use super::*;
use crate::{session_runtime::durable_open::TestStore, Service};
use connect_protocol::{
    conversations::CreateRequest,
    membership::{MembershipAction, MembershipRequest},
    Operation, Outcome as Reply,
};
use connect_session_runtime::membership::PresenceState;
use connect_store::Scope;

struct Phone {
    identity: String,
    participant: String,
    key: String,
}

/// An owner and two phones that ring for the same invitation.
struct Call {
    _tmp: tempfile::TempDir,
    world: TestStore,
    service: Arc<Service>,
    room: String,
    phones: [Phone; 2],
}

impl Call {
    async fn ring() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let world = TestStore::create(&tmp.path().join("answers.sqlite"));
        let expires = chrono::Utc::now().timestamp() + 600;
        let keys = ["phone-one", "phone-two"].map(|alias| {
            let identity = world.store.create_identity(alias).unwrap().id;
            let key = world.store.issue(&identity, Scope::operator(), expires);
            (identity, key.unwrap().id)
        });
        let service = Service::new(world.store.clone());
        service.install_canonical_runtime().unwrap();
        service.activate_session_journal().await.unwrap();
        let identities = keys.iter().map(|(identity, _)| identity.clone()).collect();
        let created = Operation::Create {
            request_id: "room".into(),
            request: CreateRequest::persistent(identities),
        };
        let Reply::Conversation(room) = service.execute(world.key.clone(), created).await.unwrap()
        else {
            panic!("missing conversation")
        };
        let phones = keys.map(|(identity, key)| {
            let known = room.participants.iter().find(|p| p.identity_id == identity);
            Phone {
                participant: known.unwrap().participant_id.clone(),
                identity,
                key,
            }
        });
        let call = Self {
            _tmp: tmp,
            world,
            service,
            room: room.id,
            phones,
        };
        let [first, second] = &call.phones;
        call.owner(
            "ring",
            None,
            invite(&[&first.participant, &second.participant]),
        )
        .await;
        call
    }

    fn runtime(&self) -> &Arc<crate::canonical_runtime::Runtime> {
        self.service.canonical_runtime.get().unwrap()
    }

    fn revision(&self) -> u64 {
        let writer = self.runtime().membership_writer().unwrap();
        writer.views.session("call").unwrap().topology_revision
    }

    /// What the Session owner itself holds. Nothing is left of an ended call.
    fn state(&self, phone: usize) -> Option<PresenceState> {
        let writer = self.runtime().membership_writer().unwrap();
        let key = SessionKey {
            tenant: TenantId::new(self.world.store.installation_id().unwrap()).unwrap(),
            session: SessionId::new("call").unwrap(),
        };
        // An ended Session has no owner any more.
        let slot = writer.runtime.resolve(&key).ok()?;
        let phone = ParticipantId::new(&self.phones[phone].participant).unwrap();
        writer
            .runtime
            .read_membership(slot, |m| Some(m.presence(&phone)?.state))
            .unwrap()
    }

    async fn owner(&self, id: &str, revision: Option<u64>, action: Action) {
        let mut request = req(id, revision, action);
        request.conversation_id = self.room.clone();
        self.service
            .execute(
                self.world.key.clone(),
                Operation::SessionControl { request },
            )
            .await
            .unwrap();
    }

    async fn answer_as(
        &self,
        phone: usize,
        id: &str,
        observed: u64,
    ) -> connect_protocol::Result<connect_protocol::transitions::OperationRecord> {
        let phone = &self.phones[phone];
        let mut request = req(id, Some(observed), accept());
        request.conversation_id = self.room.clone();
        request.by_participant = Some(phone.participant.clone());
        self.runtime()
            .accept_answer(phone.key.clone(), phone.identity.clone(), request, observed)
            .await
            .map(|(record, _)| record)
    }

    async fn answer(
        &self,
        phone: usize,
        observed: u64,
    ) -> connect_protocol::Result<connect_protocol::transitions::OperationRecord> {
        self.answer_as(phone, &format!("answer-{phone}"), observed)
            .await
    }

    /// Wait until what was decided before is saved. A removal from the
    /// conversation also takes the person out of the call. Until that is
    /// saved, nobody can read who is in the call.
    async fn settled(&self) {
        use crate::session_runtime::membership_journal::host::ReadState;
        let host = &self.runtime().membership_writer().unwrap().host;
        let state = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let state = host.read_settles(&self.room).await;
                if !matches!(state, ReadState::Changing) {
                    break state;
                }
            }
        });
        assert!(matches!(state.await.unwrap(), ReadState::Ready));
    }

    async fn refused(&self, phone: usize, observed: u64) {
        self.settled().await;
        let before = self.state(phone);
        let refusal = self.answer(phone, observed).await.unwrap_err();
        assert!(
            matches!(refusal.code.as_str(), "conflict" | "forbidden"),
            "{refusal:?}"
        );
        // A refused answer may load an ended call again, which then shows
        // the phone as gone. It never shows it as joined.
        let after = self.state(phone);
        assert!(before.is_none() || after == before, "{before:?} {after:?}");
        assert_ne!(after, Some(PresenceState::Accepted));
        assert_ne!(before, Some(PresenceState::Accepted));
        let views = &self.runtime().membership_writer().unwrap().views;
        let identity = &self.phones[phone].identity;
        assert!(views
            .operation(identity, &format!("answer-{phone}"))
            .is_none());
    }

    async fn stop(self) {
        self.service.drain_canonical_runtime().await.unwrap();
    }
}

fn cancel() -> Action {
    Action::Cancel {
        reason_code: 487,
        reason: "withdrawn".into(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_phones_that_answer_at_the_same_moment_both_stay() {
    let call = Call::ring().await;
    let rang = call.revision();
    let (first, second) = tokio::join!(call.answer(0, rang), call.answer(1, rang));
    let records = [first.unwrap(), second.unwrap()];
    assert_eq!(
        (call.state(0), call.state(1)),
        (Some(PresenceState::Accepted), Some(PresenceState::Accepted))
    );
    assert_eq!(call.revision(), rang + 2);
    // Repeating either answer returns its own first result.
    for (phone, record) in records.iter().enumerate() {
        assert_eq!(&call.answer(phone, rang).await.unwrap(), record);
    }
    assert_eq!(call.revision(), rang + 2);
    call.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_to_a_cancelled_invitation_is_refused() {
    // The owner withdraws the invitation before either phone answers.
    let call = Call::ring().await;
    let rang = call.revision();
    call.owner("cancel", Some(rang), cancel()).await;
    call.refused(0, rang).await;
    call.refused(1, rang).await;
    call.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_old_answer_cannot_accept_a_new_invitation() {
    let call = Call::ring().await;
    let rang = call.revision();
    call.answer(0, rang).await.unwrap();
    // The second phone declines and is then invited again.
    let mut decline = req(
        "decline",
        Some(call.revision()),
        Action::Reject {
            reason_code: 486,
            reason: "busy".into(),
        },
    );
    decline.conversation_id = call.room.clone();
    call.service
        .execute(
            call.phones[1].key.clone(),
            Operation::SessionControl { request: decline },
        )
        .await
        .unwrap();
    call.refused(1, rang).await;
    let phone = call.phones[1].participant.clone();
    call.owner("again", Some(call.revision()), invite(&[&phone]))
        .await;
    // The answer to the first invitation saw a revision before the new one.
    call.refused(1, rang).await;
    call.answer_as(1, "answer-again", call.revision())
        .await
        .unwrap();
    assert_eq!(call.state(1), Some(PresenceState::Accepted));
    call.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_after_the_session_ended_is_refused() {
    let call = Call::ring().await;
    let rang = call.revision();
    call.answer(0, rang).await.unwrap();
    let end = Action::End {
        reason_code: 200,
        reason: "done".into(),
    };
    call.owner("end", Some(call.revision()), end).await;
    call.refused(1, rang).await;
    call.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_without_a_current_right_is_refused() {
    // Removed from the conversation after the other phone joined.
    let call = Call::ring().await;
    let rang = call.revision();
    call.answer(0, rang).await.unwrap();
    let people = call
        .world
        .store
        .membership_snapshot(&call.world.key, &call.room);
    let request = MembershipRequest {
        operation_id: "remove".into(),
        conversation_id: call.room.clone(),
        expected_revision: people.unwrap().revision,
        change: MembershipAction::Remove {
            participant_id: call.phones[1].participant.clone(),
            reason: None,
        },
    };
    call.service
        .execute(call.world.key.clone(), Operation::Membership { request })
        .await
        .unwrap();
    call.refused(1, rang).await;
    call.stop().await;

    // Its login revoked, and separately its login expired.
    let mut call = Call::ring().await;
    let rang = call.revision();
    call.answer(0, rang).await.unwrap();
    let store = call.world.store.clone();
    let owner = store.revalidate(&call.world.key).unwrap();
    store.revoke(&owner, &call.phones[1].key).unwrap();
    call.answer(1, rang).await.unwrap_err();
    let expires = chrono::Utc::now().timestamp() + 1;
    let short = store.issue(&call.phones[1].identity, Scope::operator(), expires);
    call.phones[1].key = short.unwrap().id;
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    call.answer(1, rang).await.unwrap_err();
    assert_eq!(call.state(1), Some(PresenceState::Invited));
    call.stop().await;
}
