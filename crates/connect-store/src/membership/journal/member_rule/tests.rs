use super::*;
use crate::{append_budget::measure, Scope, Store};
use connect_protocol::{
    conversations::CreateRequest, membership::MembershipRequest, provisioning::IdentityKind,
    Operation, Outcome,
};

#[test]
fn membership_rows_require_current_revision_authority_capacity_and_witness() {
    let add = Route {
        request: Event::ConversationParticipantAdd,
        effect: Effect::JournalChangeMembership,
        applied: Event::MembershipAddApplied,
        active: true,
    };
    let update = Route {
        request: Event::ConversationParticipantUpdate,
        effect: Effect::JournalChangeMembership,
        applied: Event::MembershipUpdateApplied,
        active: true,
    };
    let remove = Route {
        request: Event::ConversationParticipantRemove,
        effect: Effect::JournalChangeMembership,
        applied: Event::MembershipRemoveApplied,
        active: false,
    };
    let leave = Route {
        request: Event::MembershipLeave,
        effect: Effect::JournalLeaveMembership,
        applied: Event::MembershipRemoveApplied,
        active: false,
    };
    assert!(select(leave, Membership::Removed, 5, 5, true, true).is_err());
    // A departure does not wait for admission capacity.
    assert!(select(leave, Membership::Active, 5, 5, true, false).is_ok());
    assert!(select(add, Membership::Absent, 5, 5, true, false).is_err());
    assert!(select(add, Membership::Active, 5, 5, true, true).is_err());
    assert!(select(update, Membership::Removed, 5, 5, true, true).is_err());
    assert!(select(remove, Membership::Absent, 5, 5, true, true).is_err());
    for (route, prior) in [
        (add, Membership::Absent),
        (add, Membership::Removed),
        (update, Membership::Active),
        (remove, Membership::Active),
        (leave, Membership::Active),
    ] {
        assert!(select(route, prior, 5, 5, false, true).is_err());
        assert!(select(route, prior, 4, 5, true, true).is_err());
        let state = select(route, prior, 5, 5, true, true).unwrap();
        assert!(settle(state, route, false, 9).is_err());
        assert!(settle(state, route, true, 0).is_err());
        settle(state, route, true, 9).unwrap();
        let change = MemberChange { prior, state };
        assert!(change.dispose(false, true).is_err());
        assert!(change.dispose(true, false).is_err());
    }
}

thread_local! {
    pub(super) static DISPOSED: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
}

#[test]
fn failed_membership_writes_dispose_only_their_exact_prior_and_allow_the_same_retry() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("rollback.sqlite3"), Default::default())
            .unwrap();
    let alice = store.create_identity("alice").unwrap().id;
    let bob = store.create_identity("bob").unwrap().id;
    let carol = store.create_identity("carol").unwrap().id;
    let key = store
        .issue(&alice, Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    let Outcome::Conversation(room) = store
        .execute(
            &key,
            &Operation::Create {
                request_id: "open".into(),
                request: CreateRequest::persistent(vec![bob]),
            },
        )
        .unwrap()
    else {
        panic!("room")
    };
    let snapshot = || store.membership_snapshot(&key, &room.id).unwrap();
    let add = MembershipAction::Add {
        identity_id: carol,
        kind: IdentityKind::Human,
        role: "guest".into(),
    };
    let retry = |id: &str, change: MembershipAction, expected: &str| {
        let before = snapshot();
        let request = MembershipRequest {
            operation_id: id.into(),
            conversation_id: room.id.clone(),
            expected_revision: before.revision,
            change,
        };
        DISPOSED.set(None);
        store
            .connection()
            .unwrap()
            .execute_batch(
                "CREATE TEMP TRIGGER reject_change AFTER INSERT ON main.durable_journal_facts
             WHEN NEW.subject_kind=26 BEGIN SELECT RAISE(ABORT,'reject membership'); END;",
            )
            .unwrap();
        assert!(store.execute_membership(&key, request.clone()).is_err());
        store
            .connection()
            .unwrap()
            .execute_batch("DROP TRIGGER temp.reject_change")
            .unwrap();
        assert_eq!(DISPOSED.take(), Some(expected));
        assert_eq!(snapshot(), before);
        let result = store.execute_membership(&key, request.clone()).unwrap();
        assert_eq!(store.execute_membership(&key, request).unwrap(), result);
        assert_eq!(snapshot().revision, before.revision + 1);
        assert_eq!(
            DISPOSED.take(),
            None,
            "commit and replay cannot be rollbacks"
        );
        let MembershipOutcome::Participant { participant, .. } = result else {
            panic!("participant")
        };
        participant
    };
    let first = retry("add", add.clone(), "ORCH-MEMBER/rollback-absent");
    let departed = retry(
        "remove",
        MembershipAction::Remove {
            participant_id: first.participant_id.clone(),
            reason: None,
        },
        "ORCH-MEMBER/rollback-active",
    );
    assert!(!departed.active);
    let next = retry("readmit", add.clone(), "ORCH-MEMBER/rollback-removed");
    assert_eq!(first.participant_id, next.participant_id);
    assert_eq!(next.membership_epoch, first.membership_epoch + 1);
    let stale = MembershipRequest {
        operation_id: "stale".into(),
        conversation_id: room.id,
        expected_revision: room.revision,
        change: add,
    };
    assert_eq!(
        store.execute_membership(&key, stale).unwrap_err().code,
        "conflict"
    );
    assert_eq!(DISPOSED.take(), None, "a refusal never enters changing");
}

#[test]
fn mounted_member_changes_recover_exact_epochs_with_only_journal_writes() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("members.sqlite3"), Default::default())
            .unwrap();
    let alice = store.create_identity("alice").unwrap().id;
    let bob = store.create_identity("bob").unwrap().id;
    let carol = store.create_identity("carol").unwrap().id;
    let key = store
        .issue(&alice, Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    let Outcome::Conversation(room) = store
        .execute(
            &key,
            &Operation::Create {
                request_id: "open".into(),
                request: CreateRequest::persistent(vec![bob]),
            },
        )
        .unwrap()
    else {
        panic!("room")
    };
    let request = |id: &str, expected_revision: u64, change: MembershipAction| MembershipRequest {
        operation_id: id.into(),
        conversation_id: room.id.clone(),
        expected_revision,
        change,
    };
    let add = MembershipAction::Add {
        identity_id: carol.clone(),
        kind: IdentityKind::Human,
        role: "guest".into(),
    };
    let apply = |r: MembershipRequest| {
        let MembershipOutcome::Participant { participant, .. } =
            measure(&store, &r.operation_id, (1, 1), || {
                store.execute_membership(&key, r.clone())
            })
            .unwrap()
        else {
            panic!("participant")
        };
        participant
    };
    let admitted = apply(request("add", room.revision, add.clone()));
    let role = MembershipAction::UpdateRole {
        participant_id: admitted.participant_id.clone(),
        role: "observer".into(),
    };
    let stale = request("stale", room.revision, role.clone());
    assert_eq!(
        measure(&store, "member-stale", (1, 0), || store
            .execute_membership(&key, stale.clone()))
        .unwrap_err()
        .code,
        "conflict"
    );
    let changed = apply(request("update", room.revision + 1, role));
    assert_eq!(changed.role, "observer");
    assert_eq!(changed.membership_epoch, admitted.membership_epoch);
    let removed = apply(request(
        "remove",
        room.revision + 2,
        MembershipAction::Remove {
            participant_id: admitted.participant_id.clone(),
            reason: Some("departed".into()),
        },
    ));
    assert!(!removed.active);
    let again = request("readmit", room.revision + 3, add);
    let current = apply(again.clone());
    assert_eq!(admitted.participant_id, current.participant_id);
    assert_eq!(admitted.membership_epoch + 1, current.membership_epoch);

    // Cross the body, the principal and the delivery epoch independently,
    // even with an otherwise authentic mutation ID and a positive sequence.
    {
        let c = store.connection().unwrap();
        let original = super::super::membership_recovery(&c, 0).unwrap().into_iter()
            .find(|e| matches!(&e.fact.phase, Phase::Immediate { mutation_id, .. } if mutation_id == "add")).unwrap();
        let pending = || {
            let (_, proposal) = super::super::prepared(original.fact.clone()).unwrap();
            let proposal = proposal.unwrap();
            let state = select(
                proposal.route.unwrap(),
                Membership::Absent,
                room.revision,
                room.revision,
                true,
                true,
            )
            .unwrap();
            Changing {
                proposal,
                member: Some(MemberChange {
                    prior: Membership::Absent,
                    state,
                }),
                invitations: Vec::new(),
            }
        };
        for field in 0..3 {
            let mut crossed = original.fact.clone();
            match field {
                0 => crossed.actor_k += 1,
                1 => crossed.body.push(b' '),
                _ => crossed.deliveries[0].membership_epoch = Some(99),
            }
            assert!(pending().commit(&[crossed], original.seq).is_err());
        }
        pending()
            .commit(std::slice::from_ref(&original.fact), original.seq)
            .unwrap();

        // Re-seal a structurally valid role change for an absent target at
        // the correct revision. Authenticity alone cannot skip YAML-008.
        let update = super::super::membership_recovery(&c, 0).unwrap().into_iter()
            .find(|e| matches!(&e.fact.phase, Phase::Immediate { mutation_id, .. } if mutation_id == "update")).unwrap();
        let owner = store.require_runtime_owner().unwrap();
        let identities = &owner.session_writer.get().unwrap().originals.identities;
        let writer = store.test_writer().unwrap();
        let mut before = Grants::default();
        let mut info = super::super::room(&c, &room.id).unwrap();
        info.revision = room.revision;
        before.bind_room(&room.id, info).unwrap();
        let mut env = super::super::decode(&update).unwrap();
        env.decision.request.expected_revision = room.revision;
        let Ok(MembershipOutcome::Participant { revision, .. }) = &mut env.decision.result else {
            panic!("update")
        };
        *revision = room.revision + 1;
        env.seal = env.decision.seal(&writer).unwrap();
        let forged = Entry {
            seq: update.seq,
            fact: env
                .decision
                .fact(serde_json::to_vec(&env).unwrap())
                .unwrap(),
        };
        let signed = super::super::decode(&forged).unwrap();
        assert!(restore(&forged, &signed, &before, &writer, identities, None).is_err());

        let initial = super::super::decode(&original)
            .unwrap()
            .decision
            .delta
            .member
            .unwrap();
        let prior = before.rooms.get_mut(&room.id).unwrap();
        prior.members.insert(carol.clone(), initial);
        prior.advances = 1;
        // Now the target exists but the re-sealed expected revision is stale.
        assert!(restore(&forged, &signed, &before, &writer, identities, None).is_err());
        let authentic = super::super::decode(&update).unwrap();
        restore(&update, &authentic, &before, &writer, identities, None).unwrap();
        assert!(restore(
            &update,
            &authentic,
            &before,
            &writer,
            identities,
            Some(room.revision + 2)
        )
        .is_err());
    }
    let store = store.reopened_for_test();
    let seen = store.membership_snapshot(&key, &room.id).unwrap();
    assert_eq!(seen.revision, room.revision + 4);
    assert_eq!(
        seen.participants.iter().find(|m| m.identity_id == carol),
        Some(&current)
    );
    let replay = measure(&store, "readmit-retry", (0, 0), || {
        store.execute_membership(&key, again)
    })
    .unwrap();
    assert!(
        matches!(replay, MembershipOutcome::Participant { participant, .. } if participant == current)
    );
    assert_eq!(
        measure(&store, "member-stale-retry", (0, 0), || store
            .execute_membership(&key, stale))
        .unwrap_err()
        .code,
        "conflict"
    );
}

#[test]
fn invitation_cursor_keeps_its_high_watermark_across_cancellation_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("invites.sqlite3"), Default::default())
            .unwrap();
    let alice = store.create_identity("alice").unwrap().id;
    let bob = store.create_identity("bob").unwrap().id;
    let carol = store.create_identity("carol").unwrap().id;
    let issue = |identity: &str| {
        store
            .issue(identity, Scope::operator(), crate::now() + 600)
            .unwrap()
            .id
    };
    let key = issue(&alice);
    let recipient = issue(&carol);
    let invite = |name: &str| {
        let Outcome::Conversation(room) = store
            .execute(
                &key,
                &Operation::Create {
                    request_id: format!("open-{name}"),
                    request: CreateRequest::persistent(vec![bob.clone()]),
                },
            )
            .unwrap()
        else {
            panic!("room")
        };
        let MembershipOutcome::Invitation { invitation, .. } =
            measure(&store, name, (1, 1), || {
                store.execute_membership(
                    &key,
                    MembershipRequest {
                        operation_id: format!("invite-{name}"),
                        conversation_id: room.id,
                        expected_revision: room.revision,
                        change: MembershipAction::Invite {
                            identity_id: carol.clone(),
                            kind: IdentityKind::Human,
                            role: "member".into(),
                            expires_at: crate::now() + 300,
                        },
                    },
                )
            })
            .unwrap()
        else {
            panic!("invitation")
        };
        invitation
    };
    let first = invite("one");
    let second = invite("two");
    let page = store.membership_invitations(&recipient, None, 1).unwrap();
    assert_eq!(page.invitations, vec![first.clone()]);
    let cursor = page.next.unwrap();
    let third = invite("three");
    store
        .execute_membership(
            &key,
            MembershipRequest {
                operation_id: "cancel-one".into(),
                conversation_id: first.conversation_id,
                expected_revision: first.conversation_revision,
                change: MembershipAction::CancelInvitation {
                    invitation_id: first.invitation_id,
                },
            },
        )
        .unwrap();
    let page = store
        .membership_invitations(&recipient, Some(&cursor), 1)
        .unwrap();
    assert_eq!(page.invitations, vec![second.clone()]);
    assert!(page.next.is_none());
    store
        .execute_membership(
            &recipient,
            MembershipRequest {
                operation_id: "join-two".into(),
                conversation_id: second.conversation_id,
                expected_revision: second.conversation_revision,
                change: MembershipAction::Join {
                    invitation_id: second.invitation_id,
                },
            },
        )
        .unwrap();
    let reopened = store.reopened_for_test();
    assert_eq!(
        reopened
            .membership_invitations(&recipient, None, 10)
            .unwrap()
            .invitations,
        vec![third]
    );
}

#[test]
fn mounted_last_member_removal_recovers_signed_receipt_without_delivery_rows() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("empty.sqlite3"), Default::default())
            .unwrap();
    let alice = store.create_identity("alice").unwrap().id;
    let bob = store.create_identity("bob").unwrap().id;
    let key = store
        .issue(&alice, Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    let Outcome::Conversation(room) = store
        .execute(
            &key,
            &Operation::Create {
                request_id: "open".into(),
                request: CreateRequest::persistent(vec![bob.clone()]),
            },
        )
        .unwrap()
    else {
        panic!("room")
    };
    let roster = store.membership_snapshot(&key, &room.id).unwrap();
    let remove = |id: &str, who: &str, expected_revision| MembershipRequest {
        operation_id: id.into(),
        conversation_id: room.id.clone(),
        expected_revision,
        change: MembershipAction::Remove {
            participant_id: roster
                .participants
                .iter()
                .find(|p| p.identity_id == who)
                .unwrap()
                .participant_id
                .clone(),
            reason: Some("departed".into()),
        },
    };
    let capture = || {
        let c = store.connection().unwrap();
        let mut prior = Grants::default();
        prior
            .bind_room(&room.id, super::super::room(&c, &room.id).unwrap())
            .unwrap();
        let index = index(&c).unwrap();
        let state = index.0.read().unwrap();
        prior.rooms.get_mut(&room.id).unwrap().members = state.rooms[&room.id].members.clone();
        prior
    };
    let opening = capture();
    store
        .execute_membership(&key, remove("remove-bob", &bob, room.revision))
        .unwrap();
    let final_request = remove("remove-self", &alice, room.revision + 1);
    let prior = capture();
    let result = measure(&store, "remove-self", (1, 0), || {
        store.execute_membership(&key, final_request.clone())
    })
    .unwrap();
    assert!(
        matches!(&result, MembershipOutcome::Participant { participant, receipt: Some(_), revision }
        if !participant.active && participant.identity_id == alice && *revision == room.revision + 2)
    );
    {
        let c = store.connection().unwrap();
        let mut row = super::super::membership_recovery(&c, 0).unwrap().into_iter()
            .find(|e| matches!(&e.fact.phase, Phase::Immediate { mutation_id, .. } if mutation_id == "remove-self")).unwrap();
        assert!(row.fact.deliveries.is_empty());
        let owner = store.require_runtime_owner().unwrap();
        let identities = &owner.session_writer.get().unwrap().originals.identities;
        let writer = store.test_writer().unwrap();
        // Even a correctly re-sealed removal cannot omit a survivor.
        let first = super::super::membership_recovery(&c, 0).unwrap().into_iter()
            .find(|e| matches!(&e.fact.phase, Phase::Immediate { mutation_id, .. } if mutation_id == "remove-bob")).unwrap();
        let mut omitted = super::super::decode(&first).unwrap();
        restore(&first, &omitted, &opening, &writer, identities, None).unwrap();
        assert_eq!(omitted.decision.addresses.len(), 1);
        omitted.decision.addresses.clear();
        omitted.seal = omitted.decision.seal(&writer).unwrap();
        let forged = Entry {
            seq: first.seq,
            fact: omitted
                .decision
                .fact(serde_json::to_vec(&omitted).unwrap())
                .unwrap(),
        };
        let forged_env = super::super::decode(&forged).unwrap();
        assert!(restore(&forged, &forged_env, &opening, &writer, identities, None).is_err());
        let mut env = super::super::decode(&row).unwrap();
        restore(&row, &env, &prior, &writer, identities, None).unwrap();
        env.seal[0] ^= 1;
        assert!(restore(&row, &env, &prior, &writer, identities, None).is_err());
        env.seal[0] ^= 1;
        row.fact.actor_k += 1;
        assert!(restore(&row, &env, &prior, &writer, identities, None).is_err());
    }
    let reopened = store.reopened_for_test();
    assert!(reopened.membership_snapshot(&key, &room.id).is_err());
    let replay = measure(&reopened, "remove-self-retry", (0, 0), || {
        reopened.execute_membership(&key, final_request)
    })
    .unwrap();
    assert_eq!(replay, result);
}
