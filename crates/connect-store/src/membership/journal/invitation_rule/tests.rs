use super::super::{
    decode, index, member_rule::restore, membership_recovery, roles, room, Entry, Envelope, Phase,
};
use super::*;
use crate::{append_budget::measure, Scope, Store};
use connect_protocol::{
    conversations::CreateRequest, membership::MembershipRequest, provisioning::IdentityKind,
    Operation, Outcome,
};

fn invite(state: Status) -> Invite {
    Invite {
        sequence: 4,
        id: "inv".into(),
        identity: "carol".into(),
        inviter: "alice".into(),
        kind: "human".into(),
        role: "guest".into(),
        expires: 100,
        created: 10,
        state: state.name().into(),
        joined: None,
    }
}
const GOOD: Facts = Facts {
    revision: 5,
    current: true,
    reserved: true,
    now: 50,
};
fn at(invitation: Status, membership: Membership) -> State {
    State {
        participant_invitation: invitation,
        participant_membership: membership,
    }
}

#[test]
fn each_request_needs_its_own_row_guards_and_committed_fact() {
    for (action, from, to, by_invitee) in [
        (Move::Invite, Status::Absent, Status::Pending, false),
        (Move::Join, Status::Pending, Status::Joined, true),
        (Move::Decline, Status::Pending, Status::Declined, true),
        (Move::Cancel, Status::Pending, Status::Cancelled, false),
    ] {
        let new = invite(to);
        let state = at(from, Membership::Absent);
        let run = |same, principal, expected, facts| {
            select(action, state, &new, same, principal, expected, facts)
        };
        let pick = || run(true, true, 5, GOOD).unwrap();
        pick().commit(true, 9).unwrap();
        assert!(pick().commit(false, 9).is_err());
        assert!(pick().commit(true, 0).is_err());

        let code = |r: Result<Moving>| r.unwrap_err().code;
        let revoked = Facts {
            current: false,
            ..GOOD
        };
        assert_eq!(code(run(true, true, 5, revoked)), "forbidden");
        assert_eq!(code(run(true, true, 4, GOOD)), "conflict");
        assert_eq!(run(true, false, 5, GOOD).is_err(), by_invitee);
        assert_eq!(
            run(false, true, 5, GOOD).is_err(),
            action != Move::Invite,
            "{action:?} names an original"
        );
        let full = Facts {
            reserved: false,
            ..GOOD
        };
        assert_eq!(run(true, true, 5, full).is_err(), action == Move::Invite);
        // Only a join races the deadline. The invitee can still decline.
        let late = Facts { now: 100, ..GOOD };
        assert_eq!(run(true, true, 5, late).is_err(), action == Move::Join);

        for other in Status::ALL.iter().copied().filter(|s| *s != from) {
            let state = at(other, Membership::Absent);
            assert_eq!(
                code(select(action, state, &new, true, true, 5, GOOD)),
                "conflict",
                "{action:?} from {other:?}"
            );
        }
        // The decision cannot publish a state the row does not reach.
        for claimed in Status::ALL.iter().copied().filter(|s| *s != to) {
            let wrong = invite(claimed);
            assert!(select(action, state, &wrong, true, true, 5, GOOD).is_err());
        }
    }
}

#[test]
fn a_join_moves_the_appearance_and_expiry_waits_for_its_deadline() {
    let joined = invite(Status::Joined);
    for membership in [Membership::Absent, Membership::Removed] {
        let state = at(Status::Pending, membership);
        let moving = select(Move::Join, state, &joined, true, true, 5, GOOD).unwrap();
        assert_eq!(moving.state, state);
        assert_eq!(moving.reaches, at(Status::Joined, Membership::Active));
    }
    for membership in [Membership::Active, Membership::Changing] {
        let state = at(Status::Pending, membership);
        assert!(select(Move::Join, state, &joined, true, true, 5, GOOD).is_err());
    }
    let expired = invite(Status::Expired);
    let state = at(Status::Pending, Membership::Absent);
    let run = |same, now| {
        let facts = Facts { now, ..GOOD };
        select(Move::Expire, state, &expired, same, false, 5, facts)
    };
    assert!(run(true, 99).is_err());
    assert!(run(false, 100).is_err());
    run(true, 100).unwrap().commit(true, 9).unwrap();
    assert!(run(true, 100).unwrap().commit(false, 9).is_err());
}

struct Fixture {
    _dir: tempfile::TempDir,
    store: Store,
    cid: String,
    who: [String; 3],
    keys: [String; 3],
}
impl Fixture {
    fn open() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("invitations.sqlite3");
        let store = Store::initialize_owned_for_test(&path, Default::default()).unwrap();
        let who = ["alice", "bob", "carol"].map(|n| store.create_identity(n).unwrap().id);
        let keys = who.clone().map(|id| {
            let scope = Scope::collaboration(vec!["*".into()]);
            store.issue(&id, scope, crate::now() + 600).unwrap().id
        });
        let create = Operation::Create {
            request_id: "open".into(),
            request: CreateRequest::persistent(vec![]),
        };
        let Outcome::Conversation(room) = store.execute(&keys[0], &create).unwrap() else {
            panic!("room")
        };
        let f = Self {
            _dir: dir,
            store,
            cid: room.id,
            who,
            keys,
        };
        // Bob invites too, and only a manager may.
        let bob = MembershipAction::Add {
            identity_id: f.who[1].clone(),
            kind: IdentityKind::Human,
            role: "manager".into(),
        };
        f.apply(0, "add-bob", bob);
        f
    }
    fn revision(&self) -> u64 {
        let c = self.store.connection().unwrap();
        room(&c, &self.cid).unwrap().revision
    }
    fn request(&self, id: &str, change: MembershipAction) -> MembershipRequest {
        MembershipRequest {
            operation_id: id.into(),
            conversation_id: self.cid.clone(),
            expected_revision: self.revision(),
            change,
        }
    }
    /// One journal fact and nothing else is written.
    fn apply(&self, by: usize, id: &str, change: MembershipAction) -> MembershipOutcome {
        let request = self.request(id, change);
        measure(&self.store, id, (1, 1), || {
            self.store.execute_membership(&self.keys[by], request)
        })
        .unwrap()
    }
    fn invite(&self, by: usize, id: &str) -> String {
        let MembershipOutcome::Invitation { invitation, .. } = self.apply(
            by,
            id,
            MembershipAction::Invite {
                identity_id: self.who[2].clone(),
                kind: IdentityKind::Human,
                role: "guest".into(),
                expires_at: crate::now() + 300,
            },
        ) else {
            panic!("invitation")
        };
        invitation.invitation_id
    }
    fn state(&self, id: &str) -> String {
        let c = self.store.connection().unwrap();
        let grants = index(&c).unwrap();
        let state = grants.0.read().unwrap();
        state.rooms[&self.cid].invites[id].state.clone()
    }
    fn entry(&self, id: &str) -> Entry {
        let c = self.store.connection().unwrap();
        membership_recovery(&c, 0)
            .unwrap()
            .into_iter()
            .find(|e| matches!(&e.fact.phase, Phase::Immediate { mutation_id, .. } if mutation_id == id))
            .unwrap()
    }
    /// The room as it stands, detached from the owner.
    fn before(&self) -> Grants {
        let c = self.store.connection().unwrap();
        let mut copy = Grants::default();
        copy.bind_room(&self.cid, room(&c, &self.cid).unwrap())
            .unwrap();
        let grants = index(&c).unwrap();
        let state = grants.0.read().unwrap();
        copy.participants = state.participants.clone();
        copy.invitation_high = state.invitation_high;
        let old = &state.rooms[&self.cid];
        let new = copy.rooms.get_mut(&self.cid).unwrap();
        new.members = old.members.clone();
        new.invites = old.invites.clone();
        new.pending = old.pending.clone();
        copy
    }
    /// Reseal an altered decision, so only the rules can refuse it.
    fn replay(&self, id: &str, before: &Grants, alter: impl FnOnce(&mut Envelope)) -> Result<()> {
        let mut entry = self.entry(id);
        let mut env = decode(&entry)?;
        alter(&mut env);
        let writer = self.store.test_writer().unwrap();
        env.seal = env.decision.seal(&writer)?;
        entry.fact = env.decision.fact(serde_json::to_vec(&env).unwrap())?;
        let owner = self.store.require_runtime_owner().unwrap();
        let identities = &owner.session_writer.get().unwrap().originals.identities;
        restore(&entry, &env, before, &writer, identities, None)
    }
    fn reopen(self) -> Self {
        Self {
            store: self.store.reopened_for_test(),
            ..self
        }
    }
}

#[test]
fn an_invitation_round_trip_appends_once_per_command_and_survives_restart() {
    let f = Fixture::open();
    let first = f.invite(0, "one");
    assert_eq!(f.state(&first), "pending");
    f.apply(
        2,
        "decline",
        MembershipAction::Decline {
            invitation_id: first.clone(),
        },
    );
    let second = f.invite(0, "two");
    f.apply(
        0,
        "cancel",
        MembershipAction::CancelInvitation {
            invitation_id: second.clone(),
        },
    );
    let third = f.invite(1, "three");
    f.apply(
        2,
        "join",
        MembershipAction::Join {
            invitation_id: third.clone(),
        },
    );
    f.apply(2, "leave", MembershipAction::Leave {});
    let fourth = f.invite(1, "four");
    // The inviter leaves, so the invitation leaves with them.
    f.apply(1, "leave-inviter", MembershipAction::Leave {});
    let settled = |f: &Fixture| [&first, &second, &third, &fourth].map(|id| f.state(id));
    let expected = ["declined", "cancelled", "joined", "cancelled"].map(String::from);
    assert_eq!(settled(&f), expected);
    let revision = f.revision();
    let f = f.reopen();
    assert_eq!(settled(&f), expected);
    assert_eq!(f.revision(), revision);
    let again = f.invite(0, "five");
    let back = f.apply(
        2,
        "rejoin",
        MembershipAction::Join {
            invitation_id: again,
        },
    );
    assert!(
        matches!(back, MembershipOutcome::Participant { participant, .. }
        if participant.active && participant.membership_epoch == 2)
    );
}

#[test]
fn restart_refuses_a_sealed_decision_the_rows_would_not_have_made() {
    let f = Fixture::open();
    let before = f.before();
    let id = f.invite(0, "invite");
    f.replay("invite", &before, |_| ()).unwrap();
    // The same reservation cannot be made twice.
    assert!(f.replay("invite", &f.before(), |_| ()).is_err());
    // A decision cannot open an invitation in any other state.
    assert!(f
        .replay("invite", &before, |env| {
            env.decision.delta.invites[0].state = "joined".into();
            let Ok(MembershipOutcome::Invitation { invitation, .. }) = &mut env.decision.result
            else {
                panic!("invitation")
            };
            invitation.state = "joined".into();
        })
        .is_err());

    let before = f.before();
    f.apply(2, "join", MembershipAction::Join { invitation_id: id });
    f.replay("join", &before, |_| ()).unwrap();
    assert!(f.replay("join", &f.before(), |_| ()).is_err());
    assert!(f
        .replay("join", &before, |env| env.decision.delta.invites.clear())
        .is_err());
    assert!(f
        .replay("join", &before, |env| {
            env.decision.delta.invites[0].inviter = f.who[1].clone()
        })
        .is_err());
    // The clock is the decision's own, not the restart's.
    let mut lapsed = f.before();
    lapsed.rooms = before.rooms;
    let room = lapsed.rooms.get_mut(&f.cid).unwrap();
    for invite in room.invites.values_mut() {
        invite.expires = 1;
    }
    assert!(f
        .replay("join", &lapsed, |env| {
            env.decision.delta.invites[0].expires = 1
        })
        .is_err());
    f.apply(2, "leave", MembershipAction::Leave {});

    // A departure must cancel every invitation the member issued.
    f.invite(1, "by-bob");
    let before = f.before();
    f.apply(1, "leave-bob", MembershipAction::Leave {});
    f.replay("leave-bob", &before, |_| ()).unwrap();
    assert!(f
        .replay("leave-bob", &before, |env| env
            .decision
            .delta
            .invites
            .clear())
        .is_err());
}

#[test]
fn a_lapsed_invitation_expires_through_its_row_when_replaced() {
    let f = Fixture::open();
    let old = f.invite(0, "old");
    {
        let c = f.store.connection().unwrap();
        let grants = index(&c).unwrap();
        let mut state = grants.0.write().unwrap();
        let room = state.rooms.get_mut(&f.cid).unwrap();
        room.invites.get_mut(&old).unwrap().expires = crate::now() - 1;
    }
    let before = f.before();
    let new = f.invite(0, "new");
    assert_eq!(
        [f.state(&old), f.state(&new)],
        ["expired", "pending"].map(String::from)
    );
    f.replay("new", &before, |_| ()).unwrap();
    // Replacing it early, or without saying so, is refused.
    let mut early = f.before();
    early.rooms = before.rooms;
    early.invitation_high = before.invitation_high;
    assert!(f
        .replay("new", &early, |env| {
            env.decision.delta.invites.remove(0);
        })
        .is_err());
    let live = crate::now() + 300;
    let room = early.rooms.get_mut(&f.cid).unwrap();
    room.invites.get_mut(&old).unwrap().expires = live;
    assert!(f
        .replay("new", &early, |env| {
            env.decision.delta.invites[0].expires = live
        })
        .is_err());
}

#[test]
fn a_demoted_manager_takes_their_invitations_with_them() {
    let f = Fixture::open();
    let participant = |who: usize| {
        let c = f.store.connection().unwrap();
        crate::audience::member(&c, &f.who[who], &f.cid, true)
            .unwrap()
            .participant_id
    };
    let role = |who: usize, role: &str| MembershipAction::UpdateRole {
        participant_id: participant(who),
        role: role.into(),
    };
    // The creator manages whatever their role says.
    f.apply(0, "label", role(0, "manager"));
    let kept = f.invite(0, "kept");
    f.apply(0, "relabel", role(0, "participant"));
    assert_eq!(f.state(&kept), "pending");
    f.apply(
        0,
        "cancel",
        MembershipAction::CancelInvitation {
            invitation_id: kept,
        },
    );

    let old = f.invite(1, "by-bob");
    f.apply(0, "same-role", role(1, "manager"));
    assert_eq!(f.state(&old), "pending");
    let before = f.before();
    f.apply(0, "demote", role(1, "participant"));
    assert_eq!(f.state(&old), "cancelled");
    f.replay("demote", &before, |_| ()).unwrap();
    let join = f.request("late", MembershipAction::Join { invitation_id: old });
    assert!(f.store.execute_membership(&f.keys[2], join).is_err());

    // A demotion journaled before this rule named no invitation. It loads.
    f.replay("demote", &before, |env| env.decision.delta.invites.clear())
        .unwrap();
    // A change that leaves Bob a manager cannot cancel anything.
    assert!(f
        .replay("demote", &before, |env| {
            let MembershipAction::UpdateRole { role, .. } = &mut env.decision.request.change else {
                panic!("role")
            };
            *role = "manager".into();
            let member = &mut env.decision.delta.member.as_mut().unwrap().member;
            member.role = "manager".into();
            let Ok(MembershipOutcome::Participant { participant, .. }) = &mut env.decision.result
            else {
                panic!("participant")
            };
            participant.role = "manager".into();
        })
        .is_err());
    let expected = f.revision();
    let f = f.reopen();
    assert_eq!(f.revision(), expected);
}

#[test]
fn a_handoff_that_ends_a_manager_cancels_what_they_sent() {
    let f = Fixture::open();
    let id = f.invite(1, "by-bob");
    let state = |room: &Room| room.invites[&id].state.clone();
    let named = vec![id.clone()];
    for (role, cancelled, expected) in [
        ("manager", vec![], Some("pending")),
        ("observer", named.clone(), Some("cancelled")),
        // A handoff journaled before this rule names none and changes none.
        ("observer", vec![], Some("pending")),
        ("manager", named.clone(), None),
        ("observer", vec![id.clone(), id.clone()], None),
        ("observer", vec!["another".into()], None),
    ] {
        let mut grants = f.before();
        let members = &grants.rooms[&f.cid].members;
        let mut rows = [0, 1].map(|who| roles::Move {
            row: members[&f.who[who]].clone(),
            cancelled: vec![],
        });
        rows[1].row.member.role = role.into();
        rows[1].cancelled = cancelled;
        let applied = roles::apply(&mut grants, &f.cid, f.revision() + 1, rows);
        assert_eq!(applied.is_ok(), expected.is_some());
        let room = &grants.rooms[&f.cid];
        if let Some(expected) = expected {
            assert_eq!(state(room), expected);
            assert_eq!(room.pending.len(), usize::from(expected == "pending"));
        }
    }
}
