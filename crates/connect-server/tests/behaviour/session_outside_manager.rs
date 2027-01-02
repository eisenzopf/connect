//! Somebody of the conversation with `session.manage` who has no place in the
//! call ends it and changes its codecs. Nobody else does. The cancel has its
//! test in connect-service (tests/session_manager_outside.rs).
use super::*;
use connect_protocol::{
    membership::{MembershipAction, MembershipRequest},
    provisioning::IdentityKind,
    Outcome,
};

/// The four people who ask, and never had a place in the call.
struct Outside {
    manager: CanonicalHttpClient,
    participant: String,
    key: String,
    /// The manager with a login that may not manage.
    member: CanonicalHttpClient,
    /// May manage, but is no member of the conversation.
    stranger: CanonicalHttpClient,
    /// May manage, and was removed from the conversation.
    removed: CanonicalHttpClient,
}

fn manages() -> Scope {
    let mut scope = may_ask();
    scope.operations.push("session.manage".into());
    scope
}

fn may_ask() -> Scope {
    let mut scope = guest_scope();
    for operation in ["session.update", "session.cancel", "session.end"] {
        if !scope.operations.iter().any(|known| known == operation) {
            scope.operations.push(operation.into());
        }
    }
    scope
}

async fn change_members(r: &Room, operation: &str, change: MembershipAction) {
    let store = &r.f.server.store;
    let until = chrono::Utc::now().timestamp() + 600;
    let admin = store
        .issue(&r.f.client.identity_id, Scope::operator(), until)
        .unwrap()
        .id;
    let request = MembershipRequest {
        operation_id: operation.into(),
        conversation_id: r.cid.clone(),
        expected_revision: store.membership_snapshot(&admin, &r.cid).unwrap().revision,
        change,
    };
    let service = &r.f.server.service;
    service.execute_membership(admin, request).await.unwrap();
}

/// A new member of the conversation, who is not invited to the call.
async fn joins(r: &Room, name: &str) -> (String, String) {
    let identity = create_identity(&r.f, name).await;
    change_members(
        r,
        &format!("add-{name}"),
        MembershipAction::Add {
            identity_id: identity.clone(),
            kind: IdentityKind::External,
            role: "participant".into(),
        },
    )
    .await;
    let store = &r.f.server.store;
    let until = chrono::Utc::now().timestamp() + 600;
    let admin = store
        .issue(&r.f.client.identity_id, Scope::operator(), until)
        .unwrap()
        .id;
    let people = store
        .membership_snapshot(&admin, &r.cid)
        .unwrap()
        .participants;
    let one = people.iter().find(|p| p.identity_id == identity).unwrap();
    (identity, one.participant_id.clone())
}

impl Outside {
    async fn of(r: &Room) -> Self {
        let until = chrono::Utc::now().timestamp() + 600;
        let store = r.f.server.store.clone();
        let key = |identity: &str, scope| store.issue(identity, scope, until).unwrap().token;
        let (boss, participant) = joins(r, "outside-manager").await;
        let (gone, gone_participant) = joins(r, "removed-manager").await;
        let nobody = create_identity(&r.f, "stranger-manager").await;
        let remove = MembershipAction::Remove {
            participant_id: gone_participant,
            reason: None,
        };
        change_members(r, "remove-manager", remove).await;
        let boss_key = key(&boss, manages());
        Self {
            manager: http(&r.f, &boss_key).await,
            participant,
            member: http(&r.f, &key(&boss, may_ask())).await,
            stranger: http(&r.f, &key(&nobody, manages())).await,
            removed: http(&r.f, &key(&gone, manages())).await,
            key: boss_key,
        }
    }

    /// Everybody but the manager is refused, and the manager is not.
    async fn only_the_manager(&mut self, cid: &str, revision: u64, action: Action) -> Outcome {
        let name = action.name();
        let request = |who: &str| Request {
            operation_id: format!("{name}-{who}"),
            conversation_id: cid.into(),
            session_id: SESSION.into(),
            by_participant: None,
            expected_revision: Some(revision),
            action: action.clone(),
        };
        for (who, client) in [
            ("member", &mut self.member),
            ("stranger", &mut self.stranger),
            ("removed", &mut self.removed),
        ] {
            let answer = client.session_command(request(who)).await;
            assert!(
                matches!(&answer, Err(ClientError::Application(e)) if e.code == "forbidden"),
                "{name} by the {who}: {answer:?}"
            );
        }
        let done = self.manager.session_command(request("manager")).await;
        let done = done.unwrap_or_else(|e| panic!("{name} by the manager: {e:?}"));
        let again = self.manager.session_command(request("manager")).await;
        assert_eq!(again.unwrap(), done, "{name} repeated");
        done
    }
}

fn session(outcome: &Outcome) -> &connect_protocol::session_control::SessionView {
    let Outcome::SessionControl(result) = outcome else {
        panic!("{outcome:?}")
    };
    &result.session
}

/// The codecs first, which nobody hears, and then the end, which both are
/// told with the name of the manager. Media stays with who is in the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_manager_outside_the_call_changes_its_codecs_and_ends_it() {
    let mut r = room_with_audio(guest_scope(), vec![], &["g.711-mu", "g.711-a"]).await;
    let call = establish_call(&mut r).await;
    let mut outside = Outside::of(&r).await;
    let cid = r.cid.clone();

    let media = Request {
        operation_id: "media-by-manager".into(),
        conversation_id: r.cid.clone(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(1),
        action: Action::Upgrade {
            media: vec!["video".into()],
        },
    };
    let answer = outside.manager.session_command(media).await;
    assert!(
        matches!(&answer, Err(ClientError::Application(e)) if e.code == "unsupported-command"),
        "{answer:?}"
    );

    let idle = baseline(&r.guest, call.guest_handle, &mut r.host, 1000).await;
    let codecs = Action::Renegotiate {
        codec_preferences: vec!["g.711-mu".into(), "g.711-a".into()],
    };
    let (changed, heard) = with_audio(&r.guest, call.guest_handle, &mut r.host, 3000, async {
        outside.only_the_manager(&cid, 1, codecs).await
    })
    .await;
    assert_eq!(session(&changed).codec_preferences, ["g.711-mu", "g.711-a"]);
    assert_eq!(session(&changed).topology_revision, 2);
    assert_continuous("the codecs are changed", &idle, &heard);

    let why = Action::End {
        reason_code: 200,
        reason: "closed by a manager".into(),
    };
    let ended = outside.only_the_manager(&cid, 2, why.clone()).await;
    assert_eq!(session(&ended).state, "ended");
    for client in [&mut r.host, &mut r.guest] {
        let told = told(client, "session.ended").await;
        assert_eq!(told["payload"]["by"], outside.participant, "{told}");
    }

    // The same after a restart.
    drop((r.host, r.guest));
    r.f.server.shutdown().await.unwrap();
    r.f.server = RunningCanonicalServer::start(r.f.config.clone())
        .await
        .unwrap();
    let mut manager = http(&r.f, &outside.key).await;
    let request = Request {
        operation_id: format!("{}-manager", why.name()),
        conversation_id: r.cid.clone(),
        session_id: SESSION.into(),
        by_participant: None,
        expected_revision: Some(2),
        action: why,
    };
    assert_eq!(manager.session_command(request).await.unwrap(), ended);
    r.f.server.shutdown().await.unwrap();
}

async fn told(client: &mut CanonicalClient, kind: &str) -> Value {
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let frame = tokio::time::timeout_at(until, client.receive()).await;
        let frame = frame.expect("both are told").unwrap();
        if frame.kind() == kind {
            return frame.original().clone();
        }
    }
}
