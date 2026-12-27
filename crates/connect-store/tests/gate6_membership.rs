//! Public Store membership, current audience, retry and recovery behavior.
//! The companion `--lib membership::guarded_fixture_tests` suite uses the Store's
//! scoped writer for synthetic facts that public commands cannot generate.
#![allow(clippy::unwrap_used)]
use connect_protocol::{membership::*, provisioning::IdentityKind, Limits, Operation, Outcome};
use connect_store::{Scope, Store};
use rusqlite::{params, Connection};
use std::sync::{Arc, Barrier};
#[path = "common/membership.rs"]
mod common;
use common::Fixture;

#[test]
fn late_join_requires_explicit_share_and_revocation_removes_every_projection() {
    let f = Fixture::new();
    let old = f.send(0, "old", "BEFORE-JOIN");
    let carol = f.join(2, "join-carol");
    assert!(f.history(2).is_empty());
    assert!(f.context(2).items.is_empty());
    assert_eq!(f.context(2).omitted, 0);
    assert_eq!(
        f.store
            .authorize_content(&f.keys[2], &f.cid, &f.source(ContentKind::Message, &old))
            .unwrap_err()
            .code,
        "forbidden"
    );
    let original: u64 = f
        .c()
        .query_row(
            "SELECT COUNT(*) FROM message_audiences WHERE message_id=?1",
            [&old],
            |r| r.get(0),
        )
        .unwrap();
    let sharing = f.share(
        "share",
        vec![f.source(ContentKind::Message, &old)],
        &carol.participant_id,
    );
    assert_eq!(f.history(2)[0].id, old);
    assert_eq!(f.context(2).items[0].body, "BEFORE-JOIN");
    assert_eq!(
        f.c()
            .query_row(
                "SELECT COUNT(*) FROM message_audiences WHERE message_id=?1",
                [&old],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
        original
    );
    f.apply(
        0,
        "revoke",
        MembershipAction::RevokeHistoryShare {
            sharing_id: sharing,
        },
    );
    assert!(f.history(2).is_empty());
    let view = f.context(2);
    assert!(view.items.is_empty());
    assert_eq!(view.omitted, 0);
    f.send(0, "new", "AFTER-JOIN");
    assert_eq!(
        f.history(2)
            .iter()
            .map(|m| m.body.as_str())
            .collect::<Vec<_>>(),
        vec!["AFTER-JOIN"]
    );
}

#[test]
fn removal_and_readmission_fence_old_resources_receipts_and_journal_epochs() {
    let f = Fixture::new();
    let old = f.send(1, "bob-old", "OLD-EPOCH");
    let bob = f.member(1);
    f.apply(
        0,
        "remove",
        MembershipAction::Remove {
            participant_id: bob.participant_id.clone(),
            reason: None,
        },
    );
    for op in [
        Operation::History {
            conversation_id: f.cid.clone(),
            after: None,
            limit: 100,
        },
        Operation::ContextView {
            conversation_id: f.cid.clone(),
            limit: 100,
        },
        Operation::RequestStatus {
            request_id: "bob-old".into(),
        },
        Operation::Send {
            request_id: "bob-old".into(),
            conversation_id: f.cid.clone(),
            message: connect_protocol::messages::MessageDraft::text_all("OLD-EPOCH"),
        },
    ] {
        assert_eq!(
            f.store.execute(&f.keys[1], &op).unwrap_err().code,
            "forbidden"
        );
    }
    let next = f.join(1, "rejoin");
    assert_eq!(next.participant_id, bob.participant_id);
    assert_eq!(next.membership_epoch, 2);
    assert!(f.history(1).is_empty());
    assert!(f.context(1).items.is_empty());
    assert!(f
        .store
        .authorize_content(&f.keys[1], &f.cid, &f.source(ContentKind::Message, &old))
        .is_err());
    assert!(f
        .store
        .execute(
            &f.keys[1],
            &Operation::RequestStatus {
                request_id: "bob-old".into()
            }
        )
        .is_err());
    f.send(1, "fresh", "NEW-EPOCH");
    assert_eq!(f.history(1).len(), 1);
}

#[test]
fn invitation_target_cancellation_expiry_and_removing_inviter_are_authoritative() {
    let f = Fixture::new();
    let invitation = f.invite(2, "invite");
    let request = f.request(
        "join",
        MembershipAction::Join {
            invitation_id: invitation.clone(),
        },
    );
    assert_eq!(
        f.store
            .execute_membership(&f.keys[3], request.clone())
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        f.store
            .membership_invitations(&f.keys[2], None, 10)
            .unwrap()
            .invitations
            .len(),
        1
    );
    assert!(f
        .store
        .membership_invitations(&f.keys[3], None, 10)
        .unwrap()
        .invitations
        .is_empty());
    f.apply(
        2,
        "decline",
        MembershipAction::Decline {
            invitation_id: invitation.clone(),
        },
    );
    assert!(f.store.execute_membership(&f.keys[2], request).is_err());
    let expires_at = chrono::Utc::now().timestamp() + 2;
    let MembershipOutcome::Invitation { invitation, .. } = f.apply(
        0,
        "second",
        MembershipAction::Invite {
            identity_id: f.ids[2].clone(),
            kind: IdentityKind::Human,
            role: "member".into(),
            expires_at,
        },
    ) else {
        panic!("invitation")
    };
    let pending = invitation.invitation_id;
    while chrono::Utc::now().timestamp() < expires_at {
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    assert!(f
        .store
        .membership_invitations(&f.keys[2], None, 10)
        .unwrap()
        .invitations
        .is_empty());
    assert!(f
        .store
        .execute_membership(
            &f.keys[2],
            f.request(
                "expired",
                MembershipAction::Join {
                    invitation_id: pending
                }
            )
        )
        .is_err());
    let fresh = f.invite(2, "third");
    // An ordinary member cannot eject the creator who sent the invitation.
    let remove = f.request(
        "remove-inviter",
        MembershipAction::Remove {
            participant_id: f.member(0).participant_id,
            reason: None,
        },
    );
    let before = f.revision();
    assert_eq!(
        f.store
            .execute_membership(&f.keys[1], remove)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(f.revision(), before);
    assert!(f.member(0).active);
    f.apply(0, "inviter-leaves", MembershipAction::Leave {});
    assert!(f
        .store
        .execute_membership(
            &f.keys[2],
            f.request(
                "stale-invite",
                MembershipAction::Join {
                    invitation_id: fresh
                }
            )
        )
        .is_err());
}

#[test]
fn membership_receipts_replay_current_state_conflict_on_intent_and_rollback_atomically() {
    let f = Fixture::new();
    let request = f.request(
        "intent",
        MembershipAction::Invite {
            identity_id: f.ids[2].clone(),
            kind: IdentityKind::Human,
            role: "guest".into(),
            expires_at: chrono::Utc::now().timestamp() + 600,
        },
    );
    f.c().execute_batch("CREATE TRIGGER deny_membership_receipt BEFORE INSERT ON durable_journal_facts BEGIN SELECT RAISE(ABORT,'fixture disk rejection'); END").unwrap();
    let before = f.revision();
    assert_eq!(
        f.store
            .execute_membership(&f.keys[0], request.clone())
            .unwrap_err()
            .code,
        "storage-unavailable"
    );
    assert_eq!(f.revision(), before);
    assert!(f
        .store
        .membership_invitations(&f.keys[2], None, 10)
        .unwrap()
        .invitations
        .is_empty());
    f.c()
        .execute_batch("DROP TRIGGER deny_membership_receipt")
        .unwrap();
    let first = f
        .store
        .execute_membership(&f.keys[0], request.clone())
        .unwrap();
    assert_eq!(
        f.store
            .execute_membership(&f.keys[0], request.clone())
            .unwrap(),
        first
    );
    let mut changed = request.clone();
    if let MembershipAction::Invite { role, .. } = &mut changed.change {
        *role = "changed".into();
    }
    assert_eq!(
        f.store
            .execute_membership(&f.keys[0], changed)
            .unwrap_err()
            .code,
        "conflict"
    );
    let MembershipOutcome::Invitation { invitation, .. } = first else {
        panic!("invitation")
    };
    f.apply(
        0,
        "cancel",
        MembershipAction::CancelInvitation {
            invitation_id: invitation.invitation_id,
        },
    );
    let MembershipOutcome::Invitation { invitation, .. } =
        f.store.execute_membership(&f.keys[0], request).unwrap()
    else {
        panic!("receipt")
    };
    assert_eq!(invitation.state, "cancelled");
}

#[test]
fn concurrent_handles_serialize_expected_membership_revision() {
    let f = Fixture::new();
    let second = Arc::new(Store::open_owned_for_test(f.store.path(), Limits::default()).unwrap());
    let barrier = Arc::new(Barrier::new(2));
    let requests = [
        f.request(
            "race-1",
            MembershipAction::UpdateRole {
                participant_id: f.member(1).participant_id,
                role: "first".into(),
            },
        ),
        f.request(
            "race-2",
            MembershipAction::UpdateRole {
                participant_id: f.member(1).participant_id,
                role: "second".into(),
            },
        ),
    ];
    let handles = [f.store.clone(), second]
        .into_iter()
        .zip(requests)
        .map(|(store, request)| {
            let b = barrier.clone();
            let key = f.keys[0].clone();
            std::thread::spawn(move || {
                b.wait();
                store.execute_membership(&key, request)
            })
        })
        .collect::<Vec<_>>();
    let outcomes = handles
        .into_iter()
        .map(|h| h.join().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(outcomes.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(
        outcomes
            .iter()
            .filter_map(|r| r.as_ref().err())
            .next()
            .unwrap()
            .code,
        "conflict"
    );
}

#[test]
fn queued_provider_dispatch_rechecks_original_epoch_after_removal_and_readmission() {
    for who in [0, 1] {
        let f = Fixture::new();
        let operator = f
            .store
            .issue(
                &f.ids[0],
                Scope::operator(),
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap();
        f.store
            .configure_route(
                &operator.id,
                &connect_store::Route {
                    id: "vapi".into(),
                    identity_id: f.ids[1].clone(),
                    credential_id: f.keys[1].clone(),
                    conversation_id: f.cid.clone(),
                    connector: "vapi".into(),
                    target: "12345678-1234-1234-1234-123456789012".into(),
                    source: None,
                    enabled: true,
                    incoming_to: connect_protocol::messages::MessageAudience::all(),
                },
            )
            .unwrap();
        f.send(0, "queued", "DO-NOT-DISPATCH");
        if who == 0 {
            f.promote("promote", 1);
        }
        let removed = f.member(who);
        // The creator removes the member, or withdraws from the room.
        f.apply(
            0,
            "remove",
            MembershipAction::Remove {
                participant_id: removed.participant_id,
                reason: None,
            },
        );
        let inviter = 1 - who;
        let MembershipOutcome::Invitation { invitation, .. } = f.apply(
            inviter,
            "invite-back",
            MembershipAction::Invite {
                identity_id: f.ids[who].clone(),
                kind: IdentityKind::Human,
                role: "agent".into(),
                expires_at: chrono::Utc::now().timestamp() + 600,
            },
        ) else {
            panic!("invite")
        };
        f.apply(
            who,
            "join-back",
            MembershipAction::Join {
                invitation_id: invitation.invitation_id,
            },
        );
        assert!(f.store.claim_provider_job().unwrap().is_none());
        // The journal keeps the job's last state. It was never claimed, so no
        // context was selected for it.
        let (state, claimed): (String, bool) = f
            .c()
            .query_row(
                "SELECT json_extract(CAST(body AS TEXT),'$.progress.state'),
                        json_type(CAST(body AS TEXT),'$.progress.claim')<>'null'
                 FROM durable_journal_facts WHERE subject_kind=?1 ORDER BY seq DESC LIMIT 1",
                [connect_durable::session_journal::SUBJECT_PROVIDER_JOB],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(state, "cancelled");
        assert!(!claimed);
    }
}

#[test]
fn membership_sharing_backup_preserves_policy_and_schema20_is_refused_unchanged() {
    let f = Fixture::new();
    let source = f.send(0, "fact", "RESTORED-FACT");
    let carol = f.join(2, "join");
    let share = f.share(
        "share",
        vec![f.source(ContentKind::Message, &source)],
        &carol.participant_id,
    );
    let backup = f._dir.path().join("backup.sqlite3");
    let before = f.store.backup(&backup).unwrap();
    assert_eq!(Store::inspect_snapshot(&backup).unwrap(), before);
    let restored_path = f._dir.path().join("restored.sqlite3");
    std::fs::copy(&backup, &restored_path).unwrap();
    let restored = Store::open_owned_for_test(&restored_path, Limits::default()).unwrap();
    assert!(restored
        .authorize_content(&f.keys[2], &f.cid, &f.source(ContentKind::Message, &source))
        .is_ok());
    restored
        .execute_membership(
            &f.keys[0],
            f.request(
                "revoke-restored",
                MembershipAction::RevokeHistoryShare { sharing_id: share },
            ),
        )
        .unwrap();
    assert_ne!(
        Store::inspect_snapshot(&restored_path).unwrap().digest,
        before.digest
    );
    assert!(restored
        .authorize_content(&f.keys[2], &f.cid, &f.source(ContentKind::Message, &source))
        .is_err());
    let previous = f._dir.path().join("schema20.sqlite3");
    std::fs::copy(&backup, &previous).unwrap();
    let old = Connection::open(&previous).unwrap();
    old.execute_batch("PRAGMA journal_mode=DELETE;PRAGMA user_version=20")
        .unwrap();
    drop(old);
    let bytes = std::fs::read(&previous).unwrap();
    assert_eq!(
        Store::open_owned_for_test(&previous, Limits::default())
            .err()
            .unwrap()
            .code,
        "unsupported-schema"
    );
    assert_eq!(std::fs::read(&previous).unwrap(), bytes);
}

#[test]
fn expiry_during_membership_lock_wait_creates_no_invitation_receipt_or_event() {
    let f = Fixture::new();
    let expires = chrono::Utc::now().timestamp() + 2;
    let key = f
        .store
        .issue(&f.ids[0], Scope::collaboration(vec!["*".into()]), expires)
        .unwrap();
    let request = f.request(
        "expiry",
        MembershipAction::Invite {
            identity_id: f.ids[2].clone(),
            kind: IdentityKind::Human,
            role: "member".into(),
            expires_at: expires + 600,
        },
    );
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let c = f.c();
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    let store = f.store.clone();
    let running = std::thread::spawn(move || store.execute_membership(&key.id, request));
    while chrono::Utc::now().timestamp() < expires {
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    c.execute_batch("COMMIT").unwrap();
    assert_eq!(running.join().unwrap().unwrap_err().code, "unauthorized");
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
}
