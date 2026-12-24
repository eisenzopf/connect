//! Between a committed membership change and the roster its owner publishes
//! for it. Nothing is granted then, yet only a real loss may look final.
use super::membership::{change, change_with, revoke};
use super::*;
use crate::runtime_membership::{adapters, Suspended};
use connect_protocol::membership::ContentKind;
use std::future::Future;

/// What a connection's own lifetime check and a telephone's media check see.
struct Reader {
    user: String,
}

impl Reader {
    fn owner(f: &Fixture) -> Self {
        Self {
            user: f.user.clone(),
        }
    }
    fn retained(f: &Fixture, original: &RuntimeReplacement) -> Self {
        let scope = Scope::collaboration(vec!["*".into()]);
        let issued = f
            .store
            .issue(&original.retained_owner, scope, crate::now() + 600);
        Self {
            user: issued.unwrap().id,
        }
    }
    fn code(&self, f: &Fixture, original: &RuntimeReplacement) -> &'static str {
        let actor = f.store.revalidate(&self.user).unwrap();
        let c = f.store.connection().unwrap();
        let (cid, sid) = (&original.conversation, &original.session);
        let lifetime =
            crate::audience::require_original(&c, &actor, cid, ContentKind::Session, sid);
        let telephone = adapters::ready(&c, cid, sid).map(|_| ());
        let code = |read: connect_protocol::Result<()>| match read.err().map(|e| e.code) {
            None => "ok",
            Some(code) if code == "authority-busy" => "authority-busy",
            Some(code) if code == "forbidden" => "forbidden",
            Some(code) => panic!("{code}"),
        };
        let lifetime = code(lifetime);
        // A status reader holds its own grant, which the change withdrew.
        let owner = f.store.require_runtime_owner().unwrap();
        let status = owner.memberships.permit_status(&actor, original);
        if actor.identity_id == original.owner {
            assert_eq!(code(status.map(|_| ())), lifetime);
        }
        // The telephone check itself does not name one member.
        if lifetime != "forbidden" {
            assert_eq!(code(telephone), lifetime);
        }
        lifetime
    }
}

fn add_newcomer(f: &Fixture, original: &RuntimeReplacement) {
    let person = f.store.create_identity("newcomer").unwrap().id;
    change_with(f, original, &person, |held| {
        let expected = crate::membership::provisioned_revision(
            &f.store.connection().unwrap(),
            &original.conversation,
        );
        f.store
            .execute_membership_with_authority(
                &f.admin,
                MembershipRequest {
                    operation_id: "add-newcomer".into(),
                    conversation_id: original.conversation.clone(),
                    expected_revision: expected.unwrap(),
                    change: MembershipAction::Add {
                        identity_id: person.clone(),
                        kind: IdentityKind::Human,
                        role: "participant".into(),
                    },
                },
                held,
            )
            .unwrap();
    });
}

/// Runs one step and reports whether it woke a reader that was told to wait.
fn wakes(f: &Fixture, step: impl FnOnce()) -> bool {
    let mut wait = f.store.release_scope().busy();
    let mut poll = || {
        std::pin::Pin::new(&mut wait)
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_ready()
    };
    assert!(!poll());
    step();
    poll()
}

#[test]
fn adding_a_person_makes_present_members_wait_only_for_the_next_roster() {
    let (f, original) = setup();
    let readers = [Reader::owner(&f), Reader::retained(&f, &original)];
    let read = || readers.each_ref().map(|r| r.code(&f, &original));
    assert_eq!(read(), ["ok"; 2]);
    let mut next = roster(&f, &original, 2);
    add_newcomer(&f, &original);
    assert_eq!(read(), ["authority-busy"; 2]);
    next.conversation_revision += 1;
    assert!(wakes(&f, || f.store.publish_runtime_roster(next).unwrap()));
    assert_eq!(read(), ["ok"; 2]);
}

#[test]
fn a_removed_person_is_refused_before_the_next_roster_and_after_it() {
    let (f, original) = setup();
    let readers = [Reader::owner(&f), Reader::retained(&f, &original)];
    let read = || readers.each_ref().map(|r| r.code(&f, &original));
    let mut next = roster(&f, &original, 2);
    next.members
        .retain(|entry| entry.member.participant_id != original.participant);
    // Someone else's change is still unpublished when the removal commits.
    add_newcomer(&f, &original);
    change(&f, &original, |held| revoke(&f, held, &original));
    assert_eq!(read(), ["forbidden", "authority-busy"]);
    next.conversation_revision += 2;
    f.store.publish_runtime_roster(next).unwrap();
    assert_eq!(read(), ["forbidden", "ok"]);
}

#[test]
fn an_owner_that_cannot_publish_gives_every_reader_a_final_answer() {
    let (f, original) = setup();
    let reader = Reader::owner(&f);
    let read = || reader.code(&f, &original);
    let mut next = roster(&f, &original, 2);
    add_newcomer(&f, &original);
    let refuse = |only: Option<&str>| {
        f.store
            .refuse_awaited_rosters(&original.conversation, only)
            .unwrap()
    };
    refuse(Some("another-session"));
    assert_eq!(read(), "authority-busy");
    assert!(wakes(&f, || refuse(Some(&original.session))));
    assert_eq!(read(), "forbidden");
    // A late publication is complete and may still restore access.
    next.conversation_revision += 1;
    f.store.publish_runtime_roster(next).unwrap();
    assert_eq!(read(), "ok");
    // Refusing a roster nobody waits for changes nothing.
    refuse(None);
    assert_eq!(read(), "ok");
}

#[test]
fn a_change_without_a_provisioning_owner_stays_final() {
    use crate::media_authorization::established::Key;
    let (f, original) = setup();
    let reader = Reader::owner(&f);
    let owner = f.store.require_runtime_owner().unwrap();
    let changes = [Key::new("session-view", &original.session, None)].into();
    change(&f, &original, |held| {
        let c = f.store.connection_with_authority(held).unwrap();
        let mut ticket = Suspended::new();
        owner.memberships.suspend(&changes, &mut ticket).unwrap();
        owner.memberships.settle(&c, ticket, true);
    });
    assert_eq!(reader.code(&f, &original), "forbidden");
}

/// Commits changes of these keys. Each begins before the one before it ends.
fn commit(f: &Fixture, original: &RuntimeReplacement, relations: &[(&str, &str)]) {
    use crate::media_authorization::established::Key;
    let owner = f.store.require_runtime_owner().unwrap();
    change(f, original, |held| {
        let c = f.store.connection_with_authority(held).unwrap();
        let begun = relations.iter().map(|(relation, id)| {
            let mut ticket = Suspended::new();
            let changes = [Key::new(relation, id, None)].into();
            owner.memberships.suspend(&changes, &mut ticket).unwrap();
            ticket
        });
        for ticket in begun.collect::<Vec<_>>() {
            owner.memberships.settle(&c, ticket, true);
        }
    });
}

#[test]
fn an_overlapping_change_does_not_forget_that_the_owner_publishes_next() {
    let (f, original) = setup();
    let reader = Reader::owner(&f);
    let provisioning = ("conversation", original.conversation.as_str());
    let session = ("session-view", original.session.as_str());
    commit(&f, &original, &[provisioning, session]);
    assert_eq!(reader.code(&f, &original), "authority-busy");
}

#[test]
fn an_observation_does_not_revive_a_roster_that_waits_for_its_owner() {
    let (f, original) = setup();
    let reader = Reader::owner(&f);
    let observed = [("session-observation", original.session.as_str())];
    commit(&f, &original, &observed);
    assert_eq!(reader.code(&f, &original), "ok");
    add_newcomer(&f, &original);
    commit(&f, &original, &observed);
    assert_eq!(reader.code(&f, &original), "authority-busy");
    let refused = f.store.refuse_awaited_rosters(&original.conversation, None);
    refused.unwrap();
    commit(&f, &original, &observed);
    assert_eq!(reader.code(&f, &original), "forbidden");
}

fn revoke_identity(f: &Fixture, identity: &str) {
    use connect_protocol::provisioning::{ProvisioningCommand, ProvisioningOutcome};
    let found = {
        let c = f.store.connection().unwrap();
        crate::identity::directory::lookup(&c, identity)
            .unwrap()
            .outcome()
            .unwrap()
    };
    let ProvisioningOutcome::Identity { revision, .. } = found else {
        panic!("expected an identity")
    };
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store
        .execute_provisioning(
            &admin.credential_id,
            ProvisioningCommand::RevokeIdentity {
                operation_id: "revoke-former-member".into(),
                identity_id: identity.into(),
                expected_revision: revision,
            },
        )
        .unwrap();
}

/// The same call, seen from the person who did not start it.
fn other_side(f: &Fixture, original: &RuntimeReplacement) -> RuntimeReplacement {
    let c = f.store.connection().unwrap();
    let cid = &original.conversation;
    let other = crate::audience::member(&c, &original.retained_owner, cid, true).unwrap();
    RuntimeReplacement {
        tenant: original.tenant.clone(),
        owner: original.retained_owner.clone(),
        durable_keys: original.durable_keys,
        operation: original.operation.clone(),
        record: original.record.clone(),
        conversation: original.conversation.clone(),
        session: original.session.clone(),
        source: original.retained.clone(),
        retained: original.source.clone(),
        candidate: None,
        participant: other.participant_id,
        epoch: other.membership_epoch,
        initiator: original.initiator.clone(),
        retained_owner: original.owner.clone(),
        target: None,
    }
}

fn removed(roster: &mut crate::RuntimeRoster, gone: &RuntimeReplacement) {
    let entry = actor_member(roster, gone);
    entry.member.active = false;
    entry.state = "removed".into();
}

/// Nobody publishes after these revocations. The conversation's owner watches
/// its present members only, so the roster of those who stay has to last.
#[test]
fn revoking_somebody_who_already_left_keeps_the_others_connected() {
    for (initiator, published) in [(true, true), (true, false), (false, true), (false, false)] {
        let (f, original) = setup();
        let other = other_side(&f, &original);
        let (gone, stays) = if initiator {
            (&original, Reader::retained(&f, &original))
        } else {
            (&other, Reader::owner(&f))
        };
        assert_eq!(gone.owner == original.initiator, initiator);
        let mut next = roster(&f, &original, 2);
        change_with(&f, &original, &gone.owner, |held| revoke(&f, held, gone));
        removed(&mut next, gone);
        next.conversation_revision += 1;
        let directory = f
            .store
            .runtime_session_directory(&original.conversation)
            .unwrap();
        let mut next = Some(next);
        if published {
            let next = next.take().unwrap();
            f.store.publish_runtime_roster(next).unwrap();
            assert_eq!(stays.code(&f, &original), "ok");
        }
        revoke_identity(&f, &gone.owner);
        assert!(directory.current(), "nothing wakes the owner");
        if let Some(next) = next {
            f.store.publish_runtime_roster(next).unwrap();
        }
        assert_eq!(stays.code(&f, &original), "ok");
    }
}

#[test]
fn a_save_begun_before_a_removal_does_not_readmit_the_removed_person() {
    let (f, original) = setup();
    let readers = [Reader::owner(&f), Reader::retained(&f, &original)];
    let read = || readers.each_ref().map(|r| r.code(&f, &original));
    let moves = || {
        let claim = claim(&original, false);
        f.store
            .admit_runtime_operation(&f.user, crate::now() + 60, &claim, &original, &wait())
            .is_ok_and(|grant| grant.current())
    };
    let before = f
        .store
        .runtime_session_directory(&original.conversation)
        .unwrap();
    let late = |revision| roster(&f, &original, revision);
    let saves = [late(2), late(3), late(4)];
    let mut next = late(5);
    assert!(moves());
    change(&f, &original, |held| revoke(&f, held, &original));
    assert!(!before.current());
    let [during, blind, after] = saves;
    // The result is published, but only the owner ends the others' wait.
    let publish = |late| f.store.publish_provisioned_roster(late, &before);
    publish(during).unwrap();
    assert_eq!(read(), ["forbidden", "authority-busy"]);
    assert!(!moves());
    // A publisher without a directory cannot restore the removed person either.
    f.store.publish_runtime_roster(blind).unwrap();
    assert_eq!(read(), ["forbidden", "ok"]);
    assert!(!moves());
    // Nor does a late one undo the owner's own final answer.
    let waits = [("conversation", original.conversation.as_str())];
    commit(&f, &original, &waits);
    assert_eq!(read(), ["forbidden", "authority-busy"]);
    let refused = f.store.refuse_awaited_rosters(&original.conversation, None);
    refused.unwrap();
    publish(after).unwrap();
    assert_eq!(read(), ["forbidden"; 2]);
    commit(&f, &original, &waits);
    assert_eq!(read(), ["forbidden"; 2]);
    removed(&mut next, &original);
    next.conversation_revision += 1;
    f.store.publish_runtime_roster(next).unwrap();
    assert_eq!(read(), ["forbidden", "ok"]);
}

/// Nobody watches the conversation once its owner has failed to publish. A
/// later change must not promise the readers an answer again.
#[test]
fn a_later_change_stays_final_after_the_owner_has_given_up() {
    let (f, original) = setup();
    let reader = Reader::owner(&f);
    let read = || reader.code(&f, &original);
    let later = [("conversation", original.conversation.as_str())];
    let [next, again] = [2, 3].map(|revision| {
        let mut next = roster(&f, &original, revision);
        next.conversation_revision += 1;
        next
    });
    add_newcomer(&f, &original);
    assert_eq!(read(), "authority-busy");
    let give_up = || {
        f.store
            .refuse_awaited_rosters(&original.conversation, None)
            .unwrap()
    };
    give_up();
    assert_eq!(read(), "forbidden");
    commit(&f, &original, &later);
    assert_eq!(read(), "forbidden");
    // Only the owner's next publication starts this again.
    f.store.publish_runtime_roster(next).unwrap();
    assert_eq!(read(), "ok");
    commit(&f, &original, &later);
    assert_eq!(read(), "authority-busy");
    // Giving up while the list is still in force takes nothing away yet.
    f.store.publish_runtime_roster(again).unwrap();
    give_up();
    assert_eq!(read(), "ok");
    commit(&f, &original, &later);
    assert_eq!(read(), "forbidden");
}

fn directory(f: &Fixture, original: &RuntimeReplacement) -> crate::RuntimeSessionDirectory {
    let found = f.store.runtime_session_directory(&original.conversation);
    found.unwrap()
}

/// The owner that watched `before` fails, and a request activates `after`.
#[test]
fn only_a_finished_activation_promises_an_answer_again() {
    let (f, original) = setup();
    let readers = [Reader::owner(&f), Reader::retained(&f, &original)];
    let read = || readers.each_ref().map(|r| r.code(&f, &original));
    let later = [("conversation", original.conversation.as_str())];
    let next = |revision, changes| {
        let mut next = roster(&f, &original, revision);
        next.conversation_revision += changes;
        next
    };
    let saves = [next(2, 0), next(3, 0)];
    let [partial, late, finished, last] = [next(4, 1), next(5, 1), next(6, 1), next(7, 1)];
    let before = directory(&f, &original);
    f.store.watch_runtime_rosters(&before).unwrap();
    add_newcomer(&f, &original);
    f.store.abandon_runtime_rosters(&before).unwrap();
    for save in saves {
        f.store.publish_provisioned_roster(save, &before).unwrap();
        assert_eq!(read(), ["forbidden"; 2]);
        commit(&f, &original, &later);
        assert_eq!(read(), ["forbidden"; 2]);
    }
    // One roster is published, then the activation fails.
    let after = directory(&f, &original);
    f.store.publish_provisioned_roster(partial, &after).unwrap();
    assert_eq!(read(), ["ok"; 2]);
    f.store.publish_provisioned_roster(late, &before).unwrap();
    assert_eq!(read(), ["ok"; 2]);
    commit(&f, &original, &later);
    assert_eq!(read(), ["forbidden"; 2]);
    // This one finishes.
    f.store
        .publish_provisioned_roster(finished, &after)
        .unwrap();
    f.store.watch_runtime_rosters(&after).unwrap();
    assert_eq!(read(), ["ok"; 2]);
    commit(&f, &original, &later);
    assert_eq!(read(), ["authority-busy"; 2]);
    f.store.publish_provisioned_roster(last, &after).unwrap();
    assert_eq!(read(), ["ok"; 2]);
}

/// The watcher of the finished activation renews what this commit retired.
#[test]
fn a_change_before_an_activation_finishes_is_answered_by_its_watcher() {
    let (f, original) = setup();
    let reader = Reader::owner(&f);
    let read = || reader.code(&f, &original);
    let mut next = roster(&f, &original, 2);
    next.conversation_revision += 1;
    let before = directory(&f, &original);
    add_newcomer(&f, &original);
    f.store.abandon_runtime_rosters(&before).unwrap();
    let after = directory(&f, &original);
    f.store.publish_provisioned_roster(next, &after).unwrap();
    revoke_identity(&f, &original.retained_owner);
    assert!(!after.current());
    assert_eq!(read(), "forbidden");
    f.store.watch_runtime_rosters(&after).unwrap();
    assert_eq!(read(), "authority-busy");
}

/// A Session that no roster names yet has nothing to inherit.
#[test]
fn a_first_save_from_a_retired_directory_grants_nothing() {
    for watched in [true, false] {
        let (f, original) = setup();
        let reader = Reader::owner(&f);
        let first = roster(&f, &original, 2);
        let before = directory(&f, &original);
        f.store.watch_runtime_rosters(&before).unwrap();
        f.store.withdraw_runtime_roster(&original.session).unwrap();
        add_newcomer(&f, &original);
        if !watched {
            f.store.abandon_runtime_rosters(&before).unwrap();
        }
        f.store.publish_provisioned_roster(first, &before).unwrap();
        let expected = ["forbidden", "authority-busy"][usize::from(watched)];
        assert_eq!(reader.code(&f, &original), expected);
    }
}

/// This change raises no conversation revision.
#[test]
fn revoking_the_identity_of_somebody_present_retires_the_roster() {
    let (f, original) = setup();
    let reader = Reader::owner(&f);
    let before = directory(&f, &original);
    revoke_identity(&f, &original.retained_owner);
    assert!(!before.current());
    assert_eq!(reader.code(&f, &original), "authority-busy");
}
