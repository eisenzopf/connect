//! Who may remove whom, through the ordinary command path.
use super::*;
use crate::Scope;
use connect_protocol::{
    conversations::CreateRequest, provisioning::IdentityKind, Operation, Outcome,
};

const CREATOR: usize = 0;
const MANAGER: usize = 1;
const MEMBER: usize = 2;
const GUEST: usize = 3;
const ADMIN: usize = 4;

struct Fixture {
    _dir: tempfile::TempDir,
    store: Store,
    cid: String,
    who: Vec<String>,
    keys: Vec<String>,
}
impl Fixture {
    fn new() -> Self {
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
    fn request(&self, id: &str, change: MembershipAction) -> MembershipRequest {
        let c = self.store.connection().unwrap();
        MembershipRequest {
            operation_id: id.into(),
            conversation_id: self.cid.clone(),
            expected_revision: journal::room(&c, &self.cid).unwrap().revision,
            change,
        }
    }
    fn participant(&self, who: usize) -> String {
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
    fn remove(&self, by: usize, who: usize, id: &str) -> Result<MembershipOutcome> {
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
