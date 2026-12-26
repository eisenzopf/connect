#![allow(clippy::unwrap_used)]
use crate::{Scope, Store};
use connect_protocol::{
    membership::*, provisioning::IdentityKind, session_control, Limits, Operation, Outcome,
};
use serde_json::json;

struct Fixture {
    _dir: tempfile::TempDir,
    // Session commands and presence come from the installed Session host.
    host: crate::connection_control::TaskSessionHost,
    store: Store,
    identities: Vec<String>,
    keys: Vec<String>,
    cid: String,
    sid: String,
}
impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Limits::default())
                .unwrap();
        let identities: Vec<_> = ["human", "assistant", "telephone", "observer"]
            .into_iter()
            .map(|name| store.create_identity(name).unwrap().id)
            .collect();
        let keys: Vec<_> = identities
            .iter()
            .map(|id| {
                store
                    .issue(id, Scope::operator(), crate::now() + 600)
                    .unwrap()
                    .id
            })
            .collect();
        let Outcome::Conversation(conv) = store
            .execute(
                &keys[0],
                &Operation::Create {
                    request_id: "room".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(
                        identities[1..].to_vec(),
                    ),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        let host = store.session_host_for_test();
        let invitation = Operation::SessionInvite {
            request_id: "invite".into(),
            conversation_id: conv.id.clone(),
            participant_id: identities[1].clone(),
            media: vec!["audio".into()],
        };
        let Outcome::Session(session) = store.execute(&keys[0], &invitation).unwrap() else {
            panic!()
        };
        assert_eq!(
            store.execute(&keys[0], &invitation).unwrap(),
            Outcome::Session(session.clone())
        );
        Self {
            _dir: dir,
            host,
            store,
            identities,
            keys,
            cid: conv.id,
            sid: session.id,
        }
    }
    fn accept(&self) -> Operation {
        Operation::SessionAccept {
            request_id: "accept".into(),
            conversation_id: self.cid.clone(),
            session_id: self.sid.clone(),
        }
    }
    fn presence(&self) -> Vec<connect_protocol::events::SessionAppearance> {
        self.store
            .session_presence(&self.keys[0], &self.cid, &self.sid)
            .unwrap()
    }
    fn member(&self, index: usize) -> MemberView {
        crate::audience::member(
            &self.store.connection().unwrap(),
            &self.identities[index],
            &self.cid,
            true,
        )
        .unwrap()
    }
    fn change(&self, id: &str, change: MembershipAction) {
        let expected_revision = self.revision();
        let request = MembershipRequest {
            operation_id: id.into(),
            conversation_id: self.cid.clone(),
            expected_revision,
            change,
        };
        self.store
            .execute(&self.keys[0], &Operation::Membership { request })
            .unwrap();
    }
    fn revision(&self) -> u64 {
        self.store
            .membership_snapshot(&self.keys[0], &self.cid)
            .unwrap()
            .revision
    }
    /// The Session owner answers a member's removal with its next roster.
    fn publish_removed(&self, mut roster: crate::RuntimeRoster, index: usize) {
        let gone = roster
            .members
            .iter_mut()
            .find(|m| m.member.identity_id == self.identities[index])
            .unwrap();
        gone.member.active = false;
        gone.state = "removed".into();
        roster.conversation_revision = self.revision();
        roster.session.revision += 1;
        roster.session.topology_revision += 1;
        self.store.publish_runtime_roster(roster).unwrap();
    }
    fn control(
        &self,
        actor: usize,
        id: &str,
        revision: Option<u64>,
        action: session_control::Action,
    ) {
        self.store
            .execute(
                &self.keys[actor],
                &Operation::SessionControl {
                    request: session_control::Request {
                        operation_id: id.into(),
                        conversation_id: self.cid.clone(),
                        session_id: self.sid.clone(),
                        by_participant: None,
                        expected_revision: revision,
                        action,
                    },
                },
            )
            .unwrap();
    }
}

#[test]
fn invitation_presence_is_atomic_epoch_bound_and_terminal_presence_cannot_attach() {
    let f = Fixture::new();
    assert_eq!(f.presence().len(), 2);
    assert_eq!(
        f.presence().iter().filter(|p| p.state == "invited").count(),
        1
    );
    assert!(f
        .store
        .authorize_session_binding(&f.keys[0], &f.sid)
        .is_err());
    f.store.execute(&f.keys[1], &f.accept()).unwrap();
    assert!(f
        .presence()
        .iter()
        .all(|p| p.state == "present" && p.membership_epoch == 1));
    // The Session owner in the service answers a repeated command from its
    // journal. Whatever the owner answers, the Store keeps one appearance.
    let joined = f.presence();
    let _ = f.store.execute(&f.keys[1], &f.accept());
    assert_eq!(f.presence(), joined);
    f.store
        .execute(
            &f.keys[1],
            &Operation::SessionEnd {
                request_id: "end".into(),
                conversation_id: f.cid.clone(),
                session_id: f.sid.clone(),
                reason: None,
            },
        )
        .unwrap();
    assert!(f.presence().iter().all(|p| p.state == "left"));
    assert!(f
        .store
        .authorize_session_binding(&f.keys[0], &f.sid)
        .is_err());
    assert_eq!(
        f.store
            .authorize_session_lifetime(&f.keys[0], &f.sid)
            .unwrap()
            .state,
        "ended"
    );
}

#[test]
fn an_invitation_without_its_original_member_cannot_be_accepted_even_after_readmission() {
    let f = Fixture::new();
    let invited = f.member(1);
    let roster = f.host.roster_before_removal(&f.keys[0], &f.cid, &f.sid);
    let later = f.host.roster_before_removal(&f.keys[0], &f.cid, &f.sid);
    f.change(
        "remove-invited",
        MembershipAction::Remove {
            participant_id: invited.participant_id.clone(),
            reason: None,
        },
    );
    assert_eq!(
        f.store.execute(&f.keys[1], &f.accept()).unwrap_err().code,
        "forbidden"
    );
    // The refusal changed nothing: the owner still holds the open invitation.
    assert!(f.host.invited_for_test(&f.sid, &invited.participant_id));
    f.publish_removed(roster, 1);
    assert_eq!(f.presence().len(), 1);
    assert_eq!(
        f.store
            .session_view(&f.keys[0], &f.cid, &f.sid)
            .unwrap()
            .state,
        "invited"
    );

    // Readmission is a new epoch. Neither the first request nor a new one can
    // use the invitation of the earlier epoch.
    f.change(
        "readmit-invited",
        MembershipAction::Add {
            identity_id: f.identities[1].clone(),
            kind: IdentityKind::Human,
            role: "participant".into(),
        },
    );
    assert_eq!(f.member(1).membership_epoch, 2);
    f.publish_removed(later, 1);
    let mut again = f.accept();
    if let Operation::SessionAccept { request_id, .. } = &mut again {
        *request_id = "readmitted-accept".into();
    }
    for request in [f.accept(), again] {
        assert_eq!(
            f.store.execute(&f.keys[1], &request).unwrap_err().code,
            "forbidden"
        );
    }
    assert_eq!(f.presence().len(), 1);

    // An invitation of the current epoch can be accepted.
    let Outcome::Session(next) = f
        .store
        .execute(
            &f.keys[0],
            &Operation::SessionInvite {
                request_id: "invite-again".into(),
                conversation_id: f.cid.clone(),
                participant_id: f.identities[1].clone(),
                media: vec!["audio".into()],
            },
        )
        .unwrap()
    else {
        panic!()
    };
    f.store
        .execute(
            &f.keys[1],
            &Operation::SessionAccept {
                request_id: "accept-again".into(),
                conversation_id: f.cid.clone(),
                session_id: next.id.clone(),
            },
        )
        .unwrap();
    let present = f
        .store
        .session_presence(&f.keys[0], &f.cid, &next.id)
        .unwrap();
    assert_eq!(present.len(), 2);
    assert!(present.iter().all(|p| p.state == "present"));
    assert_eq!(
        present
            .iter()
            .find(|p| p.participant_id == invited.participant_id)
            .unwrap()
            .membership_epoch,
        2
    );
}

#[test]
fn four_party_presence_authorizes_current_members_and_removal_is_isolated() {
    let mut f = Fixture::new();
    f.store.execute(&f.keys[1], &f.accept()).unwrap();
    assert_eq!(
        f.store
            .authorize_session_binding(&f.keys[2], &f.sid)
            .unwrap_err()
            .code,
        "forbidden"
    );
    // The person outside a two-party Session is not in it. All four now meet in
    // one Session of their own.
    f.sid = "four-party".into();
    let capabilities = json!({"audio":["opus"]});
    f.control(
        0,
        "invite-all",
        None,
        session_control::Action::Invite {
            participants: (1..4).map(|i| f.member(i).participant_id).collect(),
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: capabilities.clone(),
        },
    );
    for index in [1, 2, 3] {
        assert_eq!(f.presence().len(), 4);
        // An open invitation is a presence, but it does not admit media.
        assert_eq!(
            f.store
                .authorize_session_binding(&f.keys[index], &f.sid)
                .unwrap_err()
                .code,
            "forbidden"
        );
        f.control(
            index,
            &format!("accept-{index}"),
            Some(index as u64 - 1),
            session_control::Action::Accept {
                capabilities: capabilities.clone(),
            },
        );
    }
    assert!(f.presence().iter().all(|p| p.state == "present"));
    for key in &f.keys {
        f.store.authorize_session_binding(key, &f.sid).unwrap();
    }
    let limited = f
        .store
        .issue(
            &f.identities[0],
            Scope::communications(vec![f.identities[1].clone()]),
            crate::now() + 600,
        )
        .unwrap();
    assert_eq!(
        f.store
            .session_presence(&limited.id, &f.cid, &f.sid)
            .unwrap()
            .len(),
        2
    );
    let removed = f.member(2);
    let roster = f.host.roster_before_removal(&f.keys[0], &f.cid, &f.sid);
    let later = f.host.roster_before_removal(&f.keys[0], &f.cid, &f.sid);
    f.change(
        "remove-third",
        MembershipAction::Remove {
            participant_id: removed.participant_id.clone(),
            reason: Some("leave media".into()),
        },
    );
    // Refused at once, before the Session owner has answered.
    assert!(f
        .store
        .authorize_session_binding(&f.keys[2], &f.sid)
        .is_err());
    f.publish_removed(roster, 2);
    assert_eq!(f.presence().len(), 3);
    assert!(f
        .store
        .authorize_session_binding(&f.keys[2], &f.sid)
        .is_err());
    for index in [0, 1, 3] {
        f.store
            .authorize_session_binding(&f.keys[index], &f.sid)
            .unwrap();
    }
    assert_eq!(
        f.store
            .authorize_session_binding(&f.keys[3], &f.sid)
            .unwrap()
            .state,
        "accepted"
    );
    f.change(
        "readmit-third",
        MembershipAction::Add {
            identity_id: f.identities[2].clone(),
            kind: IdentityKind::Human,
            role: "participant".into(),
        },
    );
    f.publish_removed(later, 2);
    assert_eq!(f.member(2).membership_epoch, 2);
    assert_eq!(f.presence().len(), 3);
    assert!(f
        .store
        .authorize_session_binding(&f.keys[2], &f.sid)
        .is_err());
    assert!(f
        .store
        .session_presence(&f.keys[0], "other-conversation", &f.sid)
        .is_err());
}

#[path = "session_presence_tests/projection.rs"]
mod projection;
