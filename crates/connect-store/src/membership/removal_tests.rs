//! Who may manage members, and who may remove whom, through the ordinary command path.
use super::*;
use crate::Scope;
use connect_protocol::{
    conversations::CreateRequest, provisioning::IdentityKind, Operation, Outcome,
};

pub(super) const CREATOR: usize = 0;
const MANAGER: usize = 1;
pub(super) const MEMBER: usize = 2;
pub(super) const GUEST: usize = 3;
pub(super) const ADMIN: usize = 4;

pub(super) struct Fixture {
    _dir: tempfile::TempDir,
    pub(super) store: Store,
    pub(super) cid: String,
    pub(super) who: Vec<String>,
    pub(super) keys: Vec<String>,
}
impl Fixture {
    pub(super) fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("removal.sqlite3");
        let store = Store::initialize_owned_for_test(&path, Default::default()).unwrap();
        let (mut who, mut keys) = (vec![], vec![]);
        for name in ["creator", "manager", "member", "guest", "admin"] {
            let id = store.create_identity(name).unwrap().id;
            let scope = if name == "admin" {
                Scope::operator()
            } else {
                Scope::collaboration(vec!["*".into()])
            };
            keys.push(store.issue(&id, scope, now() + 600).unwrap().id);
            who.push(id);
        }
        let open = Operation::Create {
            request_id: "open".into(),
            request: CreateRequest::persistent(vec![who[MEMBER].clone()]),
        };
        let Outcome::Conversation(room) = store.execute(&keys[CREATOR], &open).unwrap() else {
            panic!("room")
        };
        let f = Self {
            _dir: dir,
            store,
            cid: room.id,
            who,
            keys,
        };
        for (id, role) in [(MANAGER, "manager"), (GUEST, "guest")] {
            let add = MembershipAction::Add {
                identity_id: f.who[id].clone(),
                kind: IdentityKind::Human,
                role: role.into(),
            };
            f.run(CREATOR, role, add).unwrap();
        }
        f
    }
    fn run(&self, by: usize, id: &str, change: MembershipAction) -> Result<MembershipOutcome> {
        self.store
            .execute_membership(&self.keys[by], self.request(id, change))
    }
    pub(super) fn request(&self, id: &str, change: MembershipAction) -> MembershipRequest {
        let c = self.store.connection().unwrap();
        MembershipRequest {
            operation_id: id.into(),
            conversation_id: self.cid.clone(),
            expected_revision: journal::room(&c, &self.cid).unwrap().revision,
            change,
        }
    }
    /// As an operator restarts the server, with the limits set meanwhile.
    pub(super) fn reopen(self) -> Self {
        Self {
            store: self.store.reopened_for_test(),
            ..self
        }
    }
    pub(super) fn participant(&self, who: usize) -> String {
        let c = self.store.connection().unwrap();
        audience::member(&c, &self.who[who], &self.cid, false)
            .unwrap()
            .participant_id
    }
    fn active(&self, who: usize) -> bool {
        let c = self.store.connection().unwrap();
        audience::member(&c, &self.who[who], &self.cid, false)
            .unwrap()
            .active
    }
    pub(super) fn remove(&self, by: usize, who: usize, id: &str) -> Result<MembershipOutcome> {
        let participant_id = self.participant(who);
        self.run(
            by,
            id,
            MembershipAction::Remove {
                participant_id,
                reason: None,
            },
        )
    }
    fn refused(&self, by: usize, who: usize, id: &str) {
        assert_eq!(self.remove(by, who, id).unwrap_err().code, "forbidden");
        assert!(self.active(who), "{id}");
    }
}

#[test]
fn members_leave_managers_remove_and_only_an_administrator_removes_the_creator() {
    let f = Fixture::new();
    f.refused(MEMBER, GUEST, "member-guest");
    f.refused(MEMBER, MANAGER, "member-manager");
    f.refused(MEMBER, CREATOR, "member-creator");
    f.refused(MANAGER, CREATOR, "manager-creator");
    f.remove(MANAGER, GUEST, "manager-guest").unwrap();
    f.remove(CREATOR, MANAGER, "creator-manager").unwrap();
    // Naming yourself is leaving.
    f.remove(MEMBER, MEMBER, "member-self").unwrap();
    f.remove(ADMIN, CREATOR, "admin-creator").unwrap();
    for who in [CREATOR, MANAGER, MEMBER, GUEST] {
        assert!(!f.active(who));
    }
}

#[test]
fn removal_needs_a_role_held_now_and_an_administrator_when_nobody_manages() {
    let f = Fixture::new();
    f.run(
        CREATOR,
        "demote",
        MembershipAction::UpdateRole {
            participant_id: f.participant(MANAGER),
            role: "participant".into(),
        },
    )
    .unwrap();
    f.refused(MANAGER, GUEST, "demoted");
    // A creator who left keeps their protection but manages nothing.
    f.run(CREATOR, "leave", MembershipAction::Leave {}).unwrap();
    assert_eq!(
        f.remove(CREATOR, GUEST, "departed").unwrap_err().code,
        "forbidden"
    );
    f.refused(MANAGER, GUEST, "nobody-manages");
    f.remove(ADMIN, GUEST, "admin").unwrap();
    f.run(MEMBER, "member-leaves", MembershipAction::Leave {})
        .unwrap();
}

#[test]
fn a_manager_retries_a_removal_and_it_survives_restart() {
    let f = Fixture::new();
    let request = f.request(
        "remove",
        MembershipAction::Remove {
            participant_id: f.participant(GUEST),
            reason: Some("done".into()),
        },
    );
    let run = |store: &Store| store.execute_membership(&f.keys[MANAGER], request.clone());
    let first = run(&f.store).unwrap();
    assert_eq!(run(&f.store).unwrap(), first);
    let store = f.store.reopened_for_test();
    assert_eq!(
        store.execute_membership(&f.keys[MANAGER], request.clone()),
        Ok(first)
    );
}

#[test]
fn only_the_creator_managers_and_administrators_change_roles_add_and_invite() {
    let f = Fixture::new();
    let person = |name: &str| f.store.create_identity(name).unwrap().id;
    let role = |who: usize, role: &str| MembershipAction::UpdateRole {
        participant_id: f.participant(who),
        role: role.into(),
    };
    let add = |identity_id: String| MembershipAction::Add {
        identity_id,
        kind: IdentityKind::Human,
        role: "participant".into(),
    };
    let invite = |identity_id: String| MembershipAction::Invite {
        identity_id,
        kind: IdentityKind::Human,
        role: "participant".into(),
        expires_at: now() + 300,
    };
    let newcomer = person("newcomer");
    for by in [MEMBER, GUEST] {
        for (id, change) in [
            ("self", role(by, "manager")),
            ("other", role(MANAGER, "guest")),
            ("add", add(newcomer.clone())),
            ("invite", invite(newcomer.clone())),
        ] {
            assert_eq!(f.run(by, id, change).unwrap_err().code, "forbidden", "{id}");
        }
    }
    // Nothing above let a guest reach the removal rule.
    f.refused(GUEST, MEMBER, "guest-member");
    for (by, name) in [(CREATOR, "c"), (MANAGER, "m"), (ADMIN, "a")] {
        f.run(by, &format!("{name}-add"), add(person(name)))
            .unwrap();
        f.run(
            by,
            &format!("{name}-invite"),
            invite(person(&format!("{name}-guest"))),
        )
        .unwrap();
        f.run(by, &format!("{name}-role"), role(GUEST, name))
            .unwrap();
    }
}

#[test]
fn an_invitation_is_cancelled_by_a_manager_or_by_the_person_who_sent_it() {
    let f = Fixture::new();
    let send = |key: &str, id: &str| {
        let request = f.request(
            id,
            MembershipAction::Invite {
                identity_id: f.store.create_identity(id).unwrap().id,
                kind: IdentityKind::Human,
                role: "participant".into(),
                expires_at: now() + 300,
            },
        );
        let MembershipOutcome::Invitation { invitation, .. } =
            f.store.execute_membership(key, request).unwrap()
        else {
            panic!("invitation")
        };
        invitation.invitation_id
    };
    let cancel = |by: usize, id: &str, invitation_id: &String| {
        f.run(
            by,
            id,
            MembershipAction::CancelInvitation {
                invitation_id: invitation_id.clone(),
            },
        )
    };
    let first = send(&f.keys[MANAGER], "first");
    let refused = cancel(MEMBER, "member", &first).unwrap_err();
    assert_eq!(refused.code, "forbidden");
    cancel(CREATOR, "creator", &first).unwrap();
    // An ordinary member who invited as an administrator can withdraw it with
    // an ordinary credential. Another ordinary member can't.
    let elevated = f
        .store
        .issue(&f.who[MEMBER], Scope::operator(), now() + 600)
        .unwrap()
        .id;
    let second = send(&elevated, "second");
    let refused = cancel(GUEST, "guest", &second).unwrap_err();
    assert_eq!(refused.code, "forbidden");
    cancel(MEMBER, "own", &second).unwrap();
}

#[test]
fn a_demoted_manager_cannot_return_through_an_invitation_they_sent() {
    let f = Fixture::new();
    let friend = f.store.create_identity("friend").unwrap().id;
    let scope = Scope::collaboration(vec!["*".into()]);
    let key = f.store.issue(&friend, scope, now() + 600).unwrap().id;
    let invite = MembershipAction::Invite {
        identity_id: friend,
        kind: IdentityKind::Human,
        role: "manager".into(),
        expires_at: now() + 300,
    };
    let MembershipOutcome::Invitation { invitation, .. } =
        f.run(MANAGER, "invite", invite).unwrap()
    else {
        panic!("invitation")
    };
    let demote = MembershipAction::UpdateRole {
        participant_id: f.participant(MANAGER),
        role: "participant".into(),
    };
    f.run(CREATOR, "demote", demote).unwrap();
    let join = f.request(
        "join",
        MembershipAction::Join {
            invitation_id: invitation.invitation_id,
        },
    );
    assert!(f.store.execute_membership(&key, join).is_err());
}
