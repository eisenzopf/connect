//! What each person may read, by source kind, membership epoch, history share,
//! tenant and conversation. Every source is made by its normal command and
//! read from the installed owner.
use super::*;
use crate::membership::guarded_fixture_tests::EveryKind;
use connect_protocol::{provisioning::ProvisioningCommand, Operation, Outcome};

const ALICE: usize = 0;
const BOB: usize = 1;
const CAROL: usize = 2;
const OUTSIDER: usize = 3;

/// Whether someone reads a source at all, and whether they were in its
/// original audience.
fn reads(
    f: &EveryKind,
    identity: &str,
    conversation: &str,
    kind: ContentKind,
    id: &str,
) -> (bool, bool) {
    let c = f.store().connection().unwrap();
    let visible = visible_to_identity(&c, identity, conversation, kind, id).unwrap();
    let original = match original_to_identity(&c, identity, conversation, kind, id) {
        Ok(original) => original,
        // Someone who is not a current member is refused before any lookup,
        // except for a Session, whose roster answers.
        Err(e) => {
            assert_eq!(e.code, "forbidden");
            assert_ne!(kind, ContentKind::Session);
            assert!(member(&c, identity, conversation, true).is_err());
            false
        }
    };
    (visible, original)
}
fn revoke_identity(f: &EveryKind, who: usize) {
    let admin = f
        .store()
        .issue(
            f.identity(ALICE),
            crate::Scope::operator(),
            crate::now() + 600,
        )
        .unwrap();
    f.store()
        .execute_provisioning(
            &admin.id,
            ProvisioningCommand::RevokeIdentity {
                operation_id: "revoke-person".into(),
                identity_id: f.identity(who).into(),
                expected_revision: 0,
            },
        )
        .unwrap();
}
/// Another conversation, which Alice shares with one other person and
/// which closes when it is idle.
fn other_room(f: &EveryKind, op: &str, with: usize) -> String {
    use connect_protocol::conversations::{ConversationPolicy, CreateRequest};
    let mut request = CreateRequest::persistent(vec![f.identity(with).into()]);
    request.policy = ConversationPolicy::Ephemeral;
    request.idle_close_secs = Some(60);
    let Outcome::Conversation(room) = f
        .store()
        .execute(
            f.key(ALICE),
            &Operation::Create {
                request_id: op.into(),
                request,
            },
        )
        .unwrap()
    else {
        panic!("conversation")
    };
    room.id
}

#[test]
fn audience_answers_for_all_kinds_epochs_and_tenants() {
    let f = EveryKind::new();
    assert_eq!(f.sources.len(), 9);
    let other = other_room(&f, "other-room", CAROL);
    // Someone of another tenant, provisioned in the same installation.
    let foreign = {
        let owner = f.store().require_runtime_owner().unwrap();
        let directory = owner.identities.get().unwrap();
        let person = directory
            .create("foreign", "foreign", "tnt_other", "human", None)
            .unwrap();
        let id = person.id.clone();
        let mut c = f.store().connection().unwrap();
        let tx = c
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        let writer = f.store().test_writer().unwrap();
        crate::provisioning::journal::register(tx, &writer, &owner, directory, person, false)
            .unwrap();
        id
    };
    let carol = f.join(CAROL, "late-join");
    let share = f.share("share-everything", f.sources.clone(), &carol);
    // `bob` and `carol` say what each reads and whether as original audience.
    let check = |stage: &str, bob: (bool, bool), carol: (bool, bool)| {
        for source in &f.sources {
            let kind = source.kind;
            let expected = |who: &str| match who {
                w if w == f.identity(ALICE) => (true, true),
                // Session context starts private to the person who owns it.
                w if w == f.identity(BOB) && kind == ContentKind::ContextDelivery => (false, false),
                w if w == f.identity(BOB) => bob,
                w if w == f.identity(CAROL) => carol,
                _ => (false, false),
            };
            for who in (0..4)
                .map(|who| f.identity(who))
                .chain([foreign.as_str(), "missing"])
            {
                assert_eq!(
                    reads(&f, who, f.conversation(), kind, &source.id),
                    expected(who),
                    "{stage}: {who} {kind:?}"
                );
                // An id names a source only in its own conversation.
                for room in [other.as_str(), "missing"] {
                    assert_eq!(
                        reads(&f, who, room, kind, &source.id),
                        (false, false),
                        "{stage}: {who} {kind:?} in {room}"
                    );
                }
                assert_eq!(
                    reads(&f, who, f.conversation(), kind, "missing"),
                    (false, false),
                    "{stage}: {who} {kind:?} missing"
                );
            }
            // An id of one kind never answers for another. A transcript and an
            // observation are stored as messages.
            for wrong in &f.sources {
                let message = kind == ContentKind::Message
                    && matches!(
                        wrong.kind,
                        ContentKind::Transcript | ContentKind::Observation
                    );
                if wrong.kind != kind && !message {
                    for who in 0..3 {
                        assert_eq!(
                            reads(&f, f.identity(who), f.conversation(), kind, &wrong.id),
                            (false, false),
                            "{stage}: {kind:?} with the id of {:?}",
                            wrong.kind
                        );
                    }
                }
            }
        }
    };
    check("shared", (true, true), (true, false));
    f.readmit_bob(|| check("removed", (false, false), (true, false)));
    check("readmitted", (false, false), (true, false));
    f.unshare("unshare-everything", share);
    check("unshared", (false, false), (false, false));
}

#[test]
fn audience_rechecks_history_revocation_membership_and_identity() {
    let f = EveryKind::new();
    for (index, kind) in [ContentKind::Session, ContentKind::Message]
        .into_iter()
        .enumerate()
    {
        let op = |step: &str| format!("{step}-{index}");
        let source = vec![f.sources.iter().find(|s| s.kind == kind).unwrap().clone()];
        let id = source[0].id.clone();
        let carol_reads = || reads(&f, f.identity(CAROL), f.conversation(), kind, &id);
        let carol = f.join(CAROL, &op("join"));
        assert_eq!(carol_reads(), (false, false));
        let share = f.share(&op("share"), source.clone(), &carol);
        assert_eq!(carol_reads(), (true, false));
        f.unshare(&op("unshare"), share);
        assert_eq!(carol_reads(), (false, false));
        f.share(&op("share-again"), source.clone(), &carol);
        assert_eq!(carol_reads(), (true, false));

        // A share names one epoch. Removal ends it and readmission does not
        // bring it back.
        f.remove(CAROL, &op("remove"));
        assert_eq!(carol_reads(), (false, false));
        let readmitted = f.join(CAROL, &op("readmit"));
        assert_eq!(readmitted.membership_epoch, carol.membership_epoch + 1);
        assert_eq!(carol_reads(), (false, false));
        f.share(&op("share-new-epoch"), source, &readmitted);
        assert_eq!(carol_reads(), (true, false));
        if index == 0 {
            f.remove(CAROL, &op("leave"));
        }
    }
    let message = f.id(ContentKind::Message).to_owned();
    let answer = |history: bool| {
        let c = f.store().connection().unwrap();
        let (who, room, kind) = (f.identity(CAROL), f.conversation(), ContentKind::Message);
        if history {
            visible_to_identity(&c, who, room, kind, &message)
        } else {
            original_to_identity(&c, who, room, kind, &message)
        }
    };
    assert!(answer(true).unwrap());
    revoke_identity(&f, CAROL);
    assert!(!answer(true).unwrap());
    assert_eq!(answer(false).unwrap_err().code, "forbidden");
}

#[test]
fn original_session_authority_requires_current_epoch_and_owner_scope() {
    let f = EveryKind::new();
    let sid = f.session.id.clone();
    let actor = |who: usize| {
        crate::identity::actor_from_connection(&f.store().connection().unwrap(), f.key(who))
            .unwrap()
    };
    let bob = actor(BOB);
    // The issuer decision always agrees with the general original-audience one.
    let check = |actor: &Actor, issuer: &MemberView, id: &str| {
        let c = f.store().connection().unwrap();
        let expected = require_original(&c, actor, f.conversation(), ContentKind::Session, id)
            .map(|()| f.identity(ALICE).to_owned())
            .map_err(|e| e.code);
        let actual = session_issuer(&c, actor, f.conversation(), id)
            .map(|(resolved, owner)| {
                assert_eq!(resolved, *issuer);
                owner.unwrap()
            })
            .map_err(|e| e.code);
        assert_eq!(actual, expected);
        actual
    };
    let first = f.member(BOB);
    assert_eq!(check(&bob, &first, &sid).unwrap(), f.identity(ALICE));

    // Bob may no longer reach the person who started the Session.
    let mut narrow = bob.clone();
    narrow.scope.recipients = vec![f.identity(CAROL).into()];
    assert_eq!(check(&narrow, &first, &sid).unwrap_err(), "forbidden");

    // Reading by a history share is not the right to act.
    let carol = f.join(CAROL, "late-join");
    let source = f
        .sources
        .iter()
        .find(|s| s.kind == ContentKind::Session)
        .unwrap();
    f.share("share-session", vec![source.clone()], &carol);
    let reader = actor(CAROL);
    {
        let c = f.store().connection().unwrap();
        assert!(visible(&c, &reader, f.conversation(), ContentKind::Session, &sid).unwrap());
    }
    assert_eq!(check(&reader, &carol, &sid).unwrap_err(), "forbidden");

    // Bob's next epoch does not own the first Session, but owns its own.
    let next = f.readmit_bob(|| {
        assert_eq!(check(&bob, &first, &sid).unwrap_err(), "forbidden");
    });
    assert_eq!(next.membership_epoch, first.membership_epoch + 1);
    assert_eq!(check(&bob, &next, &sid).unwrap_err(), "forbidden");
    let later = f.start_session("later-session", BOB);
    assert_eq!(check(&bob, &next, &later.id).unwrap(), f.identity(ALICE));

    // A Session belongs to one conversation, and a new id has no owner yet.
    let other = other_room(&f, "other-room", BOB);
    let issuer = |actor: &Actor, room: &str, id: &str| {
        session_issuer(&f.store().connection().unwrap(), actor, room, id).map_err(|e| e.code)
    };
    assert_eq!(issuer(&bob, &other, &later.id).unwrap_err(), "forbidden");
    let (member, owner) = issuer(&bob, &other, "new").unwrap();
    assert_eq!(member.identity_id, bob.identity_id);
    assert_eq!(owner, None);
    assert_eq!(
        issuer(&bob, f.conversation(), "new").unwrap(),
        (next.clone(), None)
    );
    {
        let _clock = crate::test_clock::Clock::at(crate::now() + 61);
        assert_eq!(f.store().expire_idle_conversations(32).unwrap(), 1);
    }
    assert_eq!(issuer(&bob, &other, "new").unwrap_err(), "forbidden");

    revoke_identity(&f, BOB);
    assert_eq!(check(&bob, &next, &later.id).unwrap_err(), "forbidden");
}
